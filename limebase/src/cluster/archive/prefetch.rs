//! Fetch independent archive windows concurrently and deliver in revision order.
//! Each physical group must have its own durable receipt before the caller can
//! install it. An unconfirmed tail still uses ordinary sequential reconciliation.
use super::{CopyMode, get_small, install_group, receipt_path, verify_group};
use crate::{Database, Record, commit_group};
use anyhow::{Context, Result, ensure};
use bytes::{Bytes, BytesMut};
use futures_util::future::Either;
use futures_util::{Stream, StreamExt, TryStreamExt, stream};

// At most 16 MiB of encoded group bodies can wait across all windows. A
// larger group is consumed by itself at its ordinary sequential cost.
const WINDOWS: usize = 8;
const WINDOW_BYTES: usize = 2 * 1024 * 1024;

type Located = (u64, commit_group::Group);

enum Entry {
    Fetched(Result<Located>),
    Deferred {
        first: u64,
        end: u64,
        end_receipt: Option<Result<Bytes>>,
    },
}

// GetResult::bytes can collect a longer body than an erroneous server declared.
// Keep a single-chunk response zero-copy, and bound assembly across body chunks.
async fn body(object: object_store::GetResult, size: usize) -> Result<Bytes> {
    let mut stream = object.into_stream();
    let first = stream.try_next().await?.context("empty archive group")?;
    ensure!(first.len() <= size, "oversized archive group body");
    if first.len() == size {
        while let Some(trailing) = stream.try_next().await? {
            ensure!(trailing.is_empty(), "trailing archive group body");
        }
        return Ok(first);
    }
    let mut bytes = BytesMut::with_capacity(size);
    bytes.extend_from_slice(&first);
    drop(first);
    while let Some(chunk) = stream.try_next().await? {
        ensure!(
            chunk.len() <= size - bytes.len(),
            "oversized archive group body"
        );
        bytes.extend_from_slice(&chunk);
    }
    ensure!(bytes.len() == size, "short archive group body");
    Ok(bytes.freeze())
}

async fn fetch_window(archive: &Database, first: u64, end: u64, mut budget: usize) -> Vec<Entry> {
    let mut entries = Vec::new();
    let mut at = first;
    // An interior slot may be part of a differently sized physical group.
    // Reuse canonical lookup when this first partial window reaches the reader.
    if commit_group::capacity(first) != commit_group::WINDOW as usize {
        return vec![Entry::Deferred {
            first,
            end,
            end_receipt: None,
        }];
    }
    // No group crosses a window boundary and the supplied tip is confirmed.
    // The final slot therefore has its own marker even if an earlier group
    // is short. Fetch it with the first object, but only use it for that slot.
    let first_path = archive.canonical_record_path(first);
    let marker_path = receipt_path(archive, end);
    let (object, marker) = tokio::join!(
        archive.store.get(&first_path),
        get_small(archive, &marker_path)
    );
    let mut first_object = Some(object);
    let mut end_receipt = Some(
        marker.and_then(|tag| tag.with_context(|| format!("missing archive receipt at {end}"))),
    );
    loop {
        let read = async {
            let object = match first_object.take() {
                Some(result) => result?,
                None => {
                    archive
                        .store
                        .get(&archive.canonical_record_path(at))
                        .await?
                }
            };
            let Ok(size) = usize::try_from(object.meta.size) else {
                return Ok(None);
            };
            if size > budget {
                return Ok(None);
            }
            let group = commit_group::decode(archive, at, body(object, size).await?)?;
            let marker = end_receipt.take_if(|_| group.end() == end);
            let group = verify_group(archive, group, end, marker).await?;
            archive.remember_publication(at, group.end());
            Ok::<_, anyhow::Error>(Some((group, size)))
        }
        .await;
        match read {
            Ok(Some((group, size))) => {
                let last = group.end();
                entries.push(Entry::Fetched(Ok((at, group))));
                if last == end {
                    break;
                }
                budget -= size;
                at = last + 1;
            }
            Ok(None) => {
                entries.push(Entry::Deferred {
                    first: at,
                    end,
                    end_receipt,
                });
                break;
            }
            Err(err) => {
                entries.push(Entry::Fetched(Err(err)));
                break;
            }
        }
    }
    entries
}

pub(in crate::cluster) fn windows(
    archive: &Database,
    start: u64,
    through: u64,
) -> impl Stream<Item = Result<Located>> + '_ {
    windows_with_budget(archive, start, through, WINDOW_BYTES)
}

fn windows_with_budget(
    archive: &Database,
    start: u64,
    through: u64,
    budget: usize,
) -> impl Stream<Item = Result<Located>> + '_ {
    let first_window = start - (start - 1) % commit_group::WINDOW;
    stream::iter((first_window..=through).step_by(commit_group::WINDOW as usize))
        .map(move |window| {
            let end = window.saturating_add(commit_group::WINDOW - 1).min(through);
            fetch_window(archive, start.max(window), end, budget)
        })
        .buffered(WINDOWS)
        .flat_map(stream::iter)
        .flat_map(move |entry| match entry {
            Entry::Deferred {
                first,
                end,
                end_receipt,
            } => Either::Left(stream::try_unfold(
                (Some(first), end_receipt),
                move |(at, mut marker)| async move {
                    let Some(at) = at else {
                        return Ok(None);
                    };
                    let group = archive
                        .canonical_group(archive.store.as_ref(), at)
                        .await?
                        .context("missing confirmed archive group")?;
                    let tag = marker.take_if(|_| group.end() == end);
                    let group = verify_group(archive, group, end, tag).await?;
                    let next = (group.end() < end).then(|| group.end() + 1);
                    Ok(Some(((at, group), (next, marker))))
                },
            )),
            Entry::Fetched(result) => Either::Right(stream::once(std::future::ready(result))),
        })
}

pub(super) async fn restore(
    disk: &Database,
    archive: &Database,
    through: u64,
) -> Result<Option<Record>> {
    if through <= commit_group::WINDOW {
        return Ok(None);
    }
    let mut previous = None;
    let windows = windows(archive, 1, through);
    futures_util::pin_mut!(windows);
    while let Some((start, group)) = windows.try_next().await? {
        previous = install_group(
            archive,
            disk,
            previous.as_ref(),
            start,
            &group,
            0,
            CopyMode::Reconcile,
        )
        .await?
        .pop();
    }
    Ok(previous)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Receipt, cluster::archive::confirmed_group, storage::Payload};
    use std::sync::Arc;
    use uuid::Uuid;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn prefetched_full_checkpoint_cannot_join_two_authenticated_branches() -> Result<()> {
        let db = || {
            Database::new(
                Arc::new(object_store::memory::InMemory::new()),
                "fork".into(),
                [31; 32],
            )
        };
        let mut branches = Vec::new();
        for sql in ["CREATE TABLE branch_a(n)", "CREATE TABLE branch_b(n)"] {
            let source = db();
            let archive = db();
            source.execute(sql, ()).await?;
            source.execute("CREATE TABLE second(n)", ()).await?;
            let first = super::super::copy_next(&source, &archive, None, 0)
                .await?
                .unwrap();
            super::super::confirm_receipt(&archive, &first).await?;
            let second = super::super::copy_next(&source, &archive, Some(&first), 0)
                .await?
                .unwrap();
            assert!(second.is_checkpoint());
            super::super::confirm_receipt(&archive, &second).await?;
            branches.push((archive, first));
        }
        let (foreign, _) = branches.pop().unwrap();
        let (original, parent) = branches.pop().unwrap();
        let disk = db();
        disk.claim_direct_storage().await?;
        let mut replica = crate::ReadReplica::open(disk.clone()).await?;
        let verifier = replica.replay_verifier();
        let first = confirmed_group(&original, 1, 2).await?;
        assert_eq!(
            replica
                .apply_archive_batch(&original, &first, &verifier)
                .await?,
            parent.receipt
        );
        // The two groups (and their confirmations) are each genuine. A captured
        // checkpoint must still belong to the branch selected by the local tip.
        let group = confirmed_group(&foreign, 2, 2).await?;
        assert!(
            replica
                .apply_archive_batch(&foreign, &group, &verifier)
                .await
                .is_err()
        );
        assert_eq!(replica.position(), Some(parent.receipt));
        assert!(
            install_group(
                &foreign,
                &disk,
                Some(&parent),
                2,
                &group,
                0,
                CopyMode::Reconcile
            )
            .await
            .is_err()
        );
        assert!(disk.record(2).await?.is_none());

        // For a catch-up starting inside one authenticated frame the prior slot
        // is already in memory. It must produce the same refusal.
        let slots = vec![
            foreign.record_bytes(1).await?.unwrap(),
            foreign.record_bytes(2).await?.unwrap(),
        ];
        let signed = commit_group::encode(&foreign, 1, &slots)?;
        let inside = commit_group::decode(&foreign, 1, signed)?;
        assert!(
            replica
                .apply_archive_batch(&foreign, &inside, &verifier)
                .await
                .is_err()
        );
        assert!(disk.record(2).await?.is_none());
        let correct = confirmed_group(&original, 2, 2).await?;
        assert_eq!(
            replica
                .apply_archive_batch(&original, &correct, &verifier)
                .await?
                .revision,
            2
        );
        Ok(())
    }

    #[tokio::test]
    async fn prefetch_resumes_inside_a_window_and_requires_every_confirmation() -> Result<()> {
        let archive = Database::new(
            Arc::new(object_store::memory::InMemory::new()),
            "shop".into(),
            [23; 32],
        );
        for (first, end) in [(1, 5), (6, 16), (17, 32), (33, 35)] {
            let records: Vec<_> = (first..=end)
                .map(|revision| Record {
                    receipt: Receipt {
                        revision,
                        id: Uuid::new_v4(),
                    },
                    payload: Payload::Checkpoint,
                    sha256: [1; 32],
                    ranges: None,
                })
                .collect();
            let slots = records
                .iter()
                .map(|r| r.encode().map(Into::into))
                .collect::<crate::Result<Vec<_>>>()?;
            super::super::immutable(
                &archive,
                &archive.canonical_record_path(first),
                commit_group::encode(&archive, first, &slots)?,
            )
            .await?;
            super::super::confirm_receipt(&archive, records.last().unwrap()).await?;
        }
        let ranges: Vec<_> = windows(&archive, 11, 35)
            .try_collect::<Vec<_>>()
            .await?
            .into_iter()
            .map(|(at, g)| (at, g.end()))
            .collect();
        assert_eq!(ranges, vec![(11, 16), (17, 32), (33, 35)]);
        // The second group exceeds the remaining budget. Inspecting the
        // header defers its body until it is the consumer's one serial read.
        let budget = archive
            .store
            .head(&archive.canonical_record_path(1))
            .await?
            .size as usize;
        let entries = fetch_window(&archive, 1, 16, budget).await;
        assert!(matches!(
            entries.as_slice(),
            [
                Entry::Fetched(Ok((1, _))),
                Entry::Deferred {
                    first: 6,
                    end: 16,
                    ..
                }
            ]
        ));
        let recovered = windows_with_budget(&archive, 1, 35, budget)
            .try_collect::<Vec<_>>()
            .await?
            .into_iter()
            .map(|(r, g)| (r, g.end()))
            .collect::<Vec<_>>();
        assert_eq!(recovered, vec![(1, 5), (6, 16), (17, 32), (33, 35)]);
        // A valid marker for the end of the window cannot authorize an
        // earlier physical group. Check both the buffered and deferred path.
        let first_marker = receipt_path(&archive, 5);
        let original = archive.store.get(&first_marker).await?.bytes().await?;
        let other = archive
            .store
            .get(&receipt_path(&archive, 16))
            .await?
            .bytes()
            .await?;
        archive.store.put(&first_marker, other.into()).await?;
        for bytes in [0, WINDOW_BYTES] {
            let stream = windows_with_budget(&archive, 1, 35, bytes);
            futures_util::pin_mut!(stream);
            assert!(stream.try_next().await.is_err());
        }
        archive.store.put(&first_marker, original.into()).await?;
        // A later error in the *same* window still releases the first valid
        // group so a disconnected follower can expose its verified prefix.
        archive.store.delete(&receipt_path(&archive, 16)).await?;
        let partial = windows(&archive, 1, 35);
        futures_util::pin_mut!(partial);
        assert_eq!(partial.try_next().await?.unwrap().1.end(), 5);
        assert!(partial.try_next().await.is_err());
        let deferred = windows_with_budget(&archive, 1, 35, budget);
        futures_util::pin_mut!(deferred);
        assert_eq!(deferred.try_next().await?.unwrap().1.end(), 5);
        assert!(deferred.try_next().await.is_err());
        archive.store.delete(&receipt_path(&archive, 32)).await?;
        assert!(
            windows(&archive, 11, 35)
                .try_collect::<Vec<_>>()
                .await
                .is_err()
        );
        Ok(())
    }
}
