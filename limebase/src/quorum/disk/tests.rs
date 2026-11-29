use super::super::Condition;
use super::*;
use openraft::{
    EntryPayload, RaftLogReader, RaftSnapshotBuilder,
    storage::{IOFlushed, RaftLogStorage, RaftStateMachine},
    type_config::TypeConfigExt,
    type_config::alias::{CommittedLeaderIdOf, EntryOf, MembershipOf, VoteOf},
};
use redb::ReadableTableMetadata;

type Entry = EntryOf<TypeConfig>;

fn log_id(term: u64, index: u64) -> LogId {
    LogId::new(CommittedLeaderIdOf::<TypeConfig>::new(term), index)
}

fn genesis() -> Entry {
    Entry {
        log_id: log_id(0, 0),
        payload: EntryPayload::Membership(MembershipOf::<TypeConfig>::new_with_defaults(
            vec![(1..=3).collect()],
            [],
        )),
    }
}

fn entry(index: u64, term: u64, condition: Condition) -> Entry {
    Entry {
        log_id: log_id(term, index),
        payload: EntryPayload::Normal(LogCommand::Inline(Command::Put {
            key: "order".into(),
            value: vec![term as u8],
            condition,
        })),
    }
}

async fn apply(disk: &mut Disk, entries: Vec<Entry>) -> Result<()> {
    disk.apply(futures_util::stream::iter(
        entries.into_iter().map(|e| Ok((e, None))),
    ))
    .await?;
    Ok(())
}

fn staged(index: u64, byte: u8, bytes: usize) -> Entry {
    Entry {
        log_id: log_id(1, index),
        payload: EntryPayload::Normal(LogCommand::Inline(Command::Stage {
            value: vec![byte; bytes],
        })),
    }
}

async fn append_flushed(disk: &mut Disk, entries: Vec<Entry>) -> Result<()> {
    let (sent, flushed) = TypeConfig::oneshot();
    disk.append(entries, IOFlushed::signal(sent)).await?;
    flushed.await??;
    Ok(())
}

#[tokio::test]
async fn prefetched_large_log_body_survives_truncation_and_encodes_a_full_wire_command()
-> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut disk = Disk::open(dir.path(), 1, [7; 32], true, 3)?;
    let bytes = 64 * 1024;
    append_flushed(&mut disk, vec![genesis(), staged(1, 23, bytes)]).await?;
    let mut prefetched = disk.try_get_log_entries(1..=1).await?;
    disk.truncate_after(Some(log_id(0, 0))).await?;
    assert_eq!(disk.db.begin_read()?.open_table(LOG_BODIES)?.len()?, 0);
    append_flushed(&mut disk, vec![staged(1, 47, bytes)]).await?;

    let EntryPayload::Normal(cmd @ LogCommand::Stored { .. }) = prefetched.remove(0).payload else {
        bail!("large prefetch copied the command into memory")
    };
    let wire = postcard::to_allocvec(&cmd)?;
    let decoded: LogCommand = postcard::from_bytes(&wire)?;
    assert!(
        matches!(decoded, LogCommand::Inline(Command::Stage { value }) if value == vec![23; bytes])
    );
    let outbound = disk.limited_get_log_entries(1, 2).await?.remove(0);
    assert!(
        matches!(outbound.payload, EntryPayload::Normal(LogCommand::Inline(Command::Stage { value })) if value == vec![47; bytes])
    );
    Ok(())
}

#[tokio::test]
#[ignore = "writes and replays a 128 MiB backlog of large log entries"]
async fn large_replay_prefetches_headers_and_recovers_all_staged_bytes() -> Result<()> {
    const DIR: &str = "LIMEBASE_TEST_LARGE_REPLAY";
    const COUNT: u64 = 32;
    let Some(path) = std::env::var_os(DIR) else {
        let dir = tempfile::tempdir()?;
        let mut disk = Disk::open(dir.path(), 1, [7; 32], true, 3)?;
        append_flushed(&mut disk, vec![genesis()]).await?;
        for index in 1..=COUNT {
            append_flushed(
                &mut disk,
                vec![staged(index, index as u8, blob::PART_BYTES)],
            )
            .await?;
        }
        disk.save_committed(Some(log_id(1, COUNT))).await?;
        drop(disk);
        // Isolate the process resident set from fixture generation and the test harness.
        let child = std::process::Command::new(std::env::current_exe()?)
            .args(["--ignored", "--exact", "--nocapture",
                "quorum::disk::tests::large_replay_prefetches_headers_and_recovers_all_staged_bytes"])
            .env(DIR, dir.path()).status()?;
        ensure!(child.success(), "large replay process failed");
        return Ok(());
    };
    fn rss_kib() -> Option<u64> {
        let res = std::process::Command::new("ps")
            .args(["-o", "rss=", "-p", &std::process::id().to_string()])
            .output()
            .ok()?;
        std::str::from_utf8(&res.stdout).ok()?.trim().parse().ok()
    }
    let mut disk = Disk::open(Path::new(&path), 1, [7; 32], false, 3)?;
    let before = rss_kib();
    let queued = disk.try_get_log_entries(1..=COUNT).await?;
    assert_eq!(queued.len(), COUNT as usize);
    assert!(
        queued
            .iter()
            .all(|e| matches!(&e.payload, EntryPayload::Normal(LogCommand::Stored { .. })))
    );
    if let (Some(before), Some(after)) = (before, rss_kib()) {
        let delta = after.saturating_sub(before);
        eprintln!("128 MiB prefetch increased resident memory by {delta} KiB");
        assert!(delta < 32 * 1024);
    }
    drop(queued);
    let outbound = disk.limited_get_log_entries(1, COUNT + 1).await?;
    assert!(!outbound.is_empty() && outbound.len() * blob::PART_BYTES <= 64 * 1024 * 1024);
    drop(outbound);
    // Use OpenRaft's recovery routine to reapply the same complete range.
    let mut sm = disk.clone();
    openraft::StorageHelper::new(&mut disk, &mut sm)
        .with_id(1)
        .get_initial_state()
        .await?;
    assert_eq!(sm.applied_state().await?.0, Some(log_id(1, COUNT)));
    let objects = sm.db.begin_read()?.open_table(OBJECTS)?;
    for index in 1..=COUNT {
        let part = objects
            .get(format!("!part/{index:020}").as_str())?
            .context("missing part")?;
        assert_eq!(part.value().1.len(), blob::PART_BYTES);
        assert!(part.value().1.iter().all(|b| *b == index as u8));
    }
    disk.purge(log_id(1, COUNT)).await?;
    assert_eq!(disk.db.begin_read()?.open_table(LOG_BODIES)?.len()?, 0);
    Ok(())
}

#[test]
fn existing_empty_or_legacy_disk_is_never_reinitialized() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join(super::super::VoterDisk::FILENAME);
    assert!(Disk::open(dir.path(), 1, [7; 32], false, 3).is_err());
    assert!(!path.exists());
    std::fs::File::create(&path)?;
    assert!(Disk::open(dir.path(), 1, [7; 32], true, 3).is_err());
    assert_eq!(path.metadata()?.len(), 0);
    let db = Database::create(&path)?;
    let tx = db.begin_write()?;
    tx.open_table(META)?.insert("group", &[7u8; 32][..])?;
    tx.open_table(OBJECTS)?
        .insert("legacy", (5, &b"preserved"[..]))?;
    tx.commit()?;
    drop(db);
    let error = Disk::open(dir.path(), 1, [7; 32], true, 3)
        .err()
        .context("opened legacy voter")?;
    assert!(error.to_string().contains("unsupported quorum disk format"));
    let read = redb::ReadOnlyDatabase::open(path)?.begin_read()?;
    assert!(read.open_table(META)?.get("format")?.is_none());
    assert_eq!(
        read.open_table(OBJECTS)?.get("legacy")?.unwrap().value(),
        (5, &b"preserved"[..])
    );
    Ok(())
}

#[test]
fn interrupted_first_initialization_retries_without_publishing_a_partial_identity() -> Result<()> {
    const CHILD_DIR: &str = "LIMEBASE_TEST_UNPUBLISHED_VOTER";
    if let Some(path) = std::env::var_os(CHILD_DIR) {
        let _candidate = stage_voter(Path::new(&path), 1, [7; 32])?;
        std::process::exit(73);
    }
    let dir = tempfile::tempdir()?;
    let status = std::process::Command::new(std::env::current_exe()?)
        .args(["--exact", "quorum::disk::tests::interrupted_first_initialization_retries_without_publishing_a_partial_identity"])
        .env(CHILD_DIR, dir.path()).status()?;
    assert_eq!(status.code(), Some(73));
    assert!(!dir.path().join(super::super::VoterDisk::FILENAME).exists());
    assert!(Disk::open(dir.path(), 1, [7; 32], false, 3).is_err());
    // Competing retries may both prepare a candidate. Keep the successful
    // opener alive so the loser cannot obtain its exclusive redb lock.
    let ready = std::sync::Barrier::new(2);
    let (first, second) = std::thread::scope(|threads| {
        let open = || {
            ready.wait();
            Disk::open(dir.path(), 1, [7; 32], true, 3)
        };
        let other = threads.spawn(open);
        (open(), other.join().unwrap())
    });
    let winner = match (first, second) {
        (Ok(disk), Err(_)) | (Err(_), Ok(disk)) => disk,
        _ => bail!("expected exactly one initializer to hold the published voter"),
    };
    let incarnation = winner.incarnation;
    drop(winner);
    assert_eq!(
        Disk::open(dir.path(), 1, [7; 32], false, 3)?.incarnation,
        incarnation
    );
    Ok(())
}

#[tokio::test]
async fn restart_keeps_vote_committed_objects_and_replaces_only_uncommitted_suffix() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut disk = Disk::open(dir.path(), 2, [7; 32], true, 3)?;
    let incarnation = disk.incarnation;
    let vote = VoteOf::<TypeConfig>::new(1, 1);
    disk.save_vote(&vote).await?;
    let first = entry(1, 1, Condition::Absent);
    let orphan = entry(2, 1, Condition::Any);
    let (sent, flushed) = TypeConfig::oneshot();
    disk.append([genesis(), first.clone(), orphan], IOFlushed::signal(sent))
        .await?;
    flushed.await??;
    disk.save_committed(Some(first.log_id)).await?;
    apply(&mut disk, vec![genesis(), first.clone()]).await?;
    drop(disk);
    let mut disk = Disk::open(dir.path(), 2, [7; 32], false, 3)?;
    assert_eq!(disk.incarnation, incarnation);
    assert_eq!(disk.read_vote().await?, Some(vote));
    assert_eq!(disk.read_committed().await?, Some(first.log_id));
    assert!(disk.truncate_after(None).await.is_err());
    disk.truncate_after(Some(first.log_id)).await?;
    let replacement = entry(2, 2, Condition::Version(1));
    disk.append([replacement.clone()], IOFlushed::noop())
        .await?;
    disk.save_vote(&VoteOf::<TypeConfig>::new_committed(2, 3))
        .await?;
    apply(&mut disk, vec![replacement]).await?;
    drop(disk);
    assert!(Disk::open(dir.path(), 1, [7; 32], false, 3).is_err());
    assert!(Disk::open(dir.path(), 2, [9; 32], false, 3).is_err());
    let disk = Disk::open(dir.path(), 2, [7; 32], false, 3)?;
    let Outcome::Object(obj) = disk.query(&Command::Get {
        key: "order".into(),
    })?
    else {
        bail!("missing order")
    };
    assert_eq!((obj.version, obj.value), (2, vec![2]));
    Ok(())
}

#[tokio::test]
async fn flushed_append_survives_process_exit_before_commit_or_apply() -> Result<()> {
    const CHILD_DIR: &str = "LIMEBASE_TEST_APPEND_FLUSH_EXIT";
    if let Some(path) = std::env::var_os(CHILD_DIR) {
        let mut disk = Disk::open(Path::new(&path), 1, [7; 32], true, 3)?;
        let (sent, flushed) = TypeConfig::oneshot();
        disk.append(
            [genesis(), entry(1, 1, Condition::Absent)],
            IOFlushed::signal(sent),
        )
        .await?;
        flushed.await??;
        std::process::exit(73);
    }
    let dir = tempfile::tempdir()?;
    let status = std::process::Command::new(std::env::current_exe()?)
        .args([
            "--exact",
            "quorum::disk::tests::flushed_append_survives_process_exit_before_commit_or_apply",
        ])
        .env(CHILD_DIR, dir.path())
        .status()?;
    assert_eq!(status.code(), Some(73));
    let mut disk = Disk::open(dir.path(), 1, [7; 32], false, 3)?;
    let suffix = disk.try_get_log_entries(1..=1).await?;
    let [persisted] = &suffix[..] else {
        bail!("missing flushed entry");
    };
    assert_eq!(persisted.log_id, log_id(1, 1));
    let EntryPayload::Normal(LogCommand::Inline(Command::Put { key, value, .. })) =
        &persisted.payload
    else {
        bail!("unexpected flushed command");
    };
    assert_eq!(key, "order");
    assert_eq!(value, &[1]);
    assert!(disk.read_committed().await?.is_none());
    Ok(())
}

#[tokio::test]
async fn power_cut_after_application_replays_the_stable_committed_prefix() -> Result<()> {
    const CHILD_DIR: &str = "LIMEBASE_TEST_OPENRAFT_POWER_CUT_DIRECTORY";
    if let Some(path) = std::env::var_os(CHILD_DIR) {
        let mut disk = Disk::open(Path::new(&path), 1, [7; 32], true, 3)?;
        let first = entry(1, 1, Condition::Absent);
        let second = entry(2, 2, Condition::Version(1));
        let vote = VoteOf::<TypeConfig>::new_committed(2, 1);
        disk.save_vote(&vote).await?;
        disk.append(
            [genesis(), first.clone(), second.clone()],
            IOFlushed::noop(),
        )
        .await?;
        disk.save_committed(Some(second.log_id)).await?;
        apply(&mut disk, vec![genesis(), first]).await?;
        std::process::exit(73);
    }
    let dir = tempfile::tempdir()?;
    let status = std::process::Command::new(std::env::current_exe()?)
        .args([
            "--exact",
            "quorum::disk::tests::power_cut_after_application_replays_the_stable_committed_prefix",
        ])
        .env(CHILD_DIR, dir.path())
        .status()?;
    assert_eq!(status.code(), Some(73));
    let mut disk = Disk::open(dir.path(), 1, [7; 32], false, 3)?;
    assert_eq!(
        disk.read_vote().await?,
        Some(VoteOf::<TypeConfig>::new_committed(2, 1))
    );
    let mut sm = disk.clone();
    openraft::StorageHelper::new(&mut disk, &mut sm)
        .with_id(1)
        .get_initial_state()
        .await?;
    let Outcome::Object(obj) = sm.query(&Command::Get {
        key: "order".into(),
    })?
    else {
        bail!("missing order after restart")
    };
    assert_eq!((obj.version, obj.value), (2, vec![2]));
    Ok(())
}

#[tokio::test]
async fn snapshot_replaces_state_and_keeps_conditional_versions_across_compaction() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let dst_dir = tempfile::tempdir()?;
    let mut src = Disk::open(dir.path(), 1, [3; 32], true, 3)?;
    let mut target = Disk::open(dst_dir.path(), 2, [3; 32], true, 3)?;
    let first = entry(1, 1, Condition::Any);
    let tail = entry(2, 2, Condition::Version(1));
    src.append([genesis(), first.clone(), tail.clone()], IOFlushed::noop())
        .await?;
    apply(&mut src, vec![genesis(), first.clone()]).await?;
    let mut builder = src.get_snapshot_builder().await;
    apply(&mut src, vec![tail.clone()]).await?;
    let snapshot = builder.build_snapshot().await?;
    assert_eq!(snapshot.meta.last_log_id, Some(first.log_id));
    src.purge(first.log_id).await?;
    assert_eq!(
        src.get_log_state().await?.last_purged_log_id,
        Some(first.log_id)
    );
    assert_eq!(src.try_get_log_entries(..).await?.len(), 1);
    target
        .install_snapshot(&snapshot.meta, snapshot.snapshot)
        .await?;
    target.purge(first.log_id).await?;
    target.append([tail.clone()], IOFlushed::noop()).await?;
    apply(&mut target, vec![tail]).await?;
    drop(target);
    let mut reopened = Disk::open(dst_dir.path(), 2, [3; 32], false, 3)?;
    let mut sm = reopened.clone();
    openraft::StorageHelper::new(&mut reopened, &mut sm)
        .with_id(2)
        .get_initial_state()
        .await?;
    assert_eq!(
        sm.get_current_snapshot()
            .await?
            .context("missing rebuilt snapshot")?
            .meta
            .last_log_id,
        Some(log_id(2, 2))
    );
    let Outcome::Object(obj) = sm.query(&Command::Get {
        key: "order".into(),
    })?
    else {
        bail!("missing order after snapshot")
    };
    assert_eq!((obj.version, obj.value), (2, vec![2]));
    Ok(())
}

#[tokio::test]
async fn compaction_and_recovery_only_encode_rows_on_the_first_snapshot_transfer() -> Result<()> {
    let dir = tempfile::tempdir()?;
    {
        let mut disk = Disk::open(dir.path(), 1, [3; 32], true, 3)?;
        let first = entry(1, 1, Condition::Absent);
        disk.append([genesis(), first.clone()], IOFlushed::noop())
            .await?;
        apply(&mut disk, vec![genesis(), first.clone()]).await?;
        let snapshot = disk.get_snapshot_builder().await.build_snapshot().await?;
        disk.purge(first.log_id).await?;
        assert!(!snapshot.snapshot.is_spooled());
        assert!(
            !disk
                .get_current_snapshot()
                .await?
                .unwrap()
                .snapshot
                .is_spooled()
        );
    }
    let mut disk = Disk::open(dir.path(), 1, [3; 32], false, 3)?;
    let mut sm = disk.clone();
    openraft::StorageHelper::new(&mut disk, &mut sm)
        .with_id(1)
        .get_initial_state()
        .await?;
    let pinned = sm.get_current_snapshot().await?.unwrap();
    assert_eq!(pinned.meta.last_log_id, Some(log_id(1, 1)));
    assert!(!pinned.snapshot.is_spooled());

    let next = entry(2, 2, Condition::Any);
    disk.append([next.clone()], IOFlushed::noop()).await?;
    apply(&mut sm, vec![next]).await?;
    let reader = sm.get_current_snapshot().await?.unwrap();
    let (a, b) = tokio::try_join!(reader.snapshot.len(), pinned.snapshot.len())?;
    assert_eq!(a, b);
    assert!(
        sm.get_current_snapshot()
            .await?
            .unwrap()
            .snapshot
            .is_spooled()
    );
    let mut rows = 0;
    pinned
        .snapshot
        .apply([3; 32], &pinned.meta, |key, version, value| {
            assert_eq!((key, version, value), ("order", 1, &[1][..]));
            rows += 1;
            Ok(())
        })?;
    assert_eq!(rows, 1);
    Ok(())
}

#[test]
fn listing_pages_seek_past_internal_keys_and_resume_after_deleted_cursors() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let disk = Disk::open(dir.path(), 1, [4; 32], true, 3)?;
    let tx = disk.db.begin_write()?;
    {
        let mut table = tx.open_table(OBJECTS)?;
        for key in [
            " space",
            "!",
            "!part/secret",
            "!stage/old",
            "\"public",
            "orders-other/0",
        ] {
            table.insert(key, (1, &b"x"[..]))?;
        }
        for i in 0..2 * LIST_PAGE {
            table.insert(format!("orders/{i:04}").as_str(), (i as u64 + 1, &b"x"[..]))?;
        }
    }
    tx.commit()?;
    let page = |prefix: &str, after: Option<&str>| -> Result<(Vec<String>, bool)> {
        let Outcome::Objects { entries, more } = disk.query(&Command::List {
            prefix: prefix.into(),
            after: after.map(String::from),
        })?
        else {
            bail!("expected metadata")
        };
        Ok((entries.into_iter().map(|meta| meta.key).collect(), more))
    };
    let (first, more) = page("orders/", None)?;
    assert!(more);
    assert_eq!(first.len(), LIST_PAGE);
    assert_eq!(first[0], "orders/0000");
    let cursor = first.last().context("empty first page")?;
    let tx = disk.db.begin_write()?;
    tx.open_table(OBJECTS)?.remove(cursor.as_str())?;
    tx.commit()?;
    let (second, more) = page("orders/", Some(cursor))?;
    assert!(!more);
    assert_eq!(second.len(), LIST_PAGE); // Exactly one full final page.
    assert_eq!(second.first(), Some(&format!("orders/{LIST_PAGE:04}")));
    assert_eq!(
        second.last(),
        Some(&format!("orders/{:04}", 2 * LIST_PAGE - 1))
    );
    assert_eq!(page("orders/", Some("zzzz"))?, (vec![], false));
    let (root, more) = page("", None)?;
    assert!(more);
    assert_eq!(&root[..3], &[" space", "\"public", "orders-other/0"]);
    assert!(!root.iter().any(|key| key.starts_with('!')));
    let (after_reserved, _) = page("", Some("!part/secret"))?;
    assert_eq!(after_reserved[0], "\"public");
    Ok(())
}

#[tokio::test]
async fn restored_blob_can_claim_pending_parts_and_reclaim_only_unowned_bytes() -> Result<()> {
    let src_dir = tempfile::tempdir()?;
    let dst_dir = tempfile::tempdir()?;
    let mut src = Disk::open(src_dir.path(), 1, [7; 32], true, 3)?;
    let mut dst = Disk::open(dst_dir.path(), 2, [7; 32], true, 3)?;
    let stage = |value| Command::Stage { value };
    let publish = |parts, condition| Command::Assemble {
        key: "orders".into(),
        condition,
        parts,
    };
    let commands = [
        stage(vec![7; blob::PART_BYTES]),
        stage(vec![8; 23]),
        publish(vec![1, 2], Condition::Absent),
        stage(vec![9; 43]), // Abandoned.
        stage(vec![4; 17]), // Successor is pending at the snapshot boundary.
    ];
    let entries = std::iter::once(genesis())
        .chain(commands.into_iter().enumerate().map(|(i, cmd)| Entry {
            log_id: log_id(1, i as u64 + 1),
            payload: EntryPayload::Normal(LogCommand::Inline(cmd)),
        }))
        .collect::<Vec<_>>();
    apply(&mut src, entries).await?;
    let snap = src.get_snapshot_builder().await.build_snapshot().await?;
    dst.install_snapshot(&snap.meta, snap.snapshot).await?;
    let physical = |index: u64| -> Result<(Option<usize>, Option<usize>)> {
        let objects = dst.db.begin_read()?.open_table(OBJECTS)?;
        let part = objects
            .get(format!("!part/{index:020}").as_str())?
            .map(|row| row.value().1.len());
        let marker = objects
            .get(format!("!stage/{index:020}").as_str())?
            .map(|row| row.value().1.len());
        Ok((part, marker))
    };
    let read = |version, part| {
        dst.query(&Command::ReadPart {
            key: "orders".into(),
            version,
            part,
        })
    };
    let run = |index, cmd| -> Result<_> {
        let tx = dst.db.begin_write()?;
        let out = mutate(&tx, log_id(1, index), cmd)?;
        tx.commit()?;
        Ok(out)
    };
    assert_eq!(physical(1)?, (Some(blob::PART_BYTES), None));
    assert_eq!(physical(2)?, (Some(23), None));
    assert_eq!(physical(4)?, (Some(43), Some(8)));
    assert_eq!(physical(5)?, (Some(17), Some(8)));
    assert!(matches!(read(3, 0)?, Outcome::Part(v) if v == vec![7; blob::PART_BYTES]));
    assert!(matches!(read(3, 1)?, Outcome::Part(v) if v == vec![8; 23]));
    assert!(matches!(read(3, u64::MAX)?, Outcome::Precondition));
    assert!(
        matches!(dst.query(&Command::Get { key: "orders".into() })?, Outcome::Large(m) if m.size == blob::PART_BYTES as u64 + 23 && m.version == 3)
    );

    // A previously claimed part or a short interior part cannot consume
    // the other staging markers in the same proposal.
    assert!(matches!(
        run(6, publish(vec![2, 5], Condition::Any))?,
        Outcome::Missing
    ));
    assert!(matches!(
        run(7, publish(vec![5, 99], Condition::Any))?,
        Outcome::Missing
    ));
    assert_eq!(physical(5)?, (Some(17), Some(8)));
    assert!(matches!(run(8, stage(vec![5; 21]))?, Outcome::Stored(8)));
    assert!(matches!(
        run(9, publish(vec![8], Condition::Version(2)))?,
        Outcome::Precondition
    ));
    assert_eq!(physical(8)?, (None, None));
    assert!(matches!(read(3, 1)?, Outcome::Part(v) if v == vec![8; 23]));

    // The empty stretch is simulated by advancing the entry index. Only
    // marker 4 has reached expiry. Claim 5 while atomically replacing 1,2.
    let replacement = blob::STAGING_WINDOW + 4;
    assert!(
        matches!(run(replacement, publish(vec![5], Condition::Version(3)))?, Outcome::Stored(v) if v == replacement)
    );
    assert_eq!(physical(4)?, (None, None));
    assert!(matches!(
        run(replacement + 1, publish(vec![4], Condition::Any))?,
        Outcome::Missing
    ));
    assert_eq!(physical(1)?, (None, None));
    assert_eq!(physical(2)?, (None, None));
    assert_eq!(physical(5)?, (Some(17), None));
    assert!(matches!(read(3, 0)?, Outcome::Precondition));
    assert!(matches!(read(replacement, 0)?, Outcome::Part(v) if v == vec![4; 17]));
    assert!(matches!(
        run(
            replacement + 2,
            Command::Delete {
                key: "orders".into(),
                condition: Condition::Version(replacement)
            }
        )?,
        Outcome::Deleted
    ));
    assert_eq!(physical(5)?, (None, None));
    assert!(matches!(read(replacement, 0)?, Outcome::Missing));
    Ok(())
}

#[test]
fn expired_staging_marker_is_unclaimable_while_waiting_for_reclamation() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let disk = Disk::open(dir.path(), 1, [7; 32], true, 3)?;
    let tx = disk.db.begin_write()?;
    for index in 1..=2 {
        mutate(&tx, log_id(1, index), Command::Stage { value: vec![5] })?;
    }
    let publish = || Command::Assemble {
        key: "stale".into(),
        condition: Condition::Absent,
        parts: vec![2],
    };
    assert!(matches!(
        mutate(&tx, log_id(1, blob::STAGING_WINDOW + 2), publish())?,
        Outcome::Missing
    ));
    {
        let objects = tx.open_table(OBJECTS)?;
        assert!(objects.get("!part/00000000000000000001")?.is_none());
        assert!(objects.get("!part/00000000000000000002")?.is_some());
    }
    assert!(matches!(
        mutate(&tx, log_id(1, blob::STAGING_WINDOW + 3), publish())?,
        Outcome::Missing
    ));
    assert_eq!(tx.open_table(OBJECTS)?.len()?, 0);
    tx.commit()?;
    Ok(())
}

#[tokio::test]
async fn slot_creation_requires_the_applied_sql_lease_and_the_entry_term() -> Result<()> {
    use crate::quorum::LeaseGuard;
    use object_store::{ObjectStore, memory::InMemory, path::Path};

    let store = Arc::new(InMemory::new());
    let db = crate::Database::new(store.clone(), "deployment".into(), [6; 32]);
    let mut election = crate::ClusterElection::new(
        &db,
        db.storage_prefix().clone(),
        "writer".into(),
        std::time::Duration::from_secs(30),
    )?;
    let epoch = election.tick(true).await?.epoch.unwrap();
    let path = Path::from("deployment/cluster/v1/lease");
    let bytes = store.get(&path).await?.bytes().await?;
    let key = format!("coordination/{path}");
    let guard = |epoch| {
        Condition::AbsentWithLease(LeaseGuard {
            key: key.clone(),
            epoch,
        })
    };
    let put = |epoch, slot: &str| Command::Put {
        key: slot.into(),
        value: vec![7],
        condition: guard(epoch),
    };
    let dir = tempfile::tempdir()?;
    let disk = Disk::open(dir.path(), 1, [7; 32], true, 3)?;
    let tx = disk.db.begin_write()?;
    let run = |term, index, cmd| mutate(&tx, log_id(term, index), cmd);
    let term = epoch.revision;
    assert!(matches!(
        run(term, 1, put(epoch, "a"))?,
        Outcome::LeaseChanged(None)
    ));
    run(
        term,
        2,
        Command::Put {
            key: key.clone(),
            value: bytes.to_vec(),
            condition: Condition::Absent,
        },
    )?;
    let impostor = crate::Receipt {
        id: Uuid::new_v4(),
        ..epoch
    };
    assert!(
        matches!(run(term, 3, put(impostor, "a"))?, Outcome::LeaseChanged(Some(e)) if e == epoch)
    );
    assert!(matches!(run(term, 4, put(epoch, "a"))?, Outcome::Stored(4)));
    assert!(matches!(
        run(term, 5, put(epoch, "a"))?,
        Outcome::Precondition
    ));

    // The new leader hasn't installed its SQL lease yet. The old receipt is
    // still stored, but a newly proposed old-term mutation must fail.
    assert!(matches!(
        run(term + 1, 6, put(epoch, "b"))?,
        Outcome::LeaseChanged(None)
    ));
    run(term + 1, 7, Command::Stage { value: vec![9] })?;
    assert!(matches!(
        run(
            term + 1,
            8,
            Command::Assemble {
                key: "c".into(),
                condition: guard(epoch),
                parts: vec![7],
            }
        )?,
        Outcome::LeaseChanged(None)
    ));
    tx.commit()?;
    for key in ["b", "c"] {
        assert!(matches!(
            disk.query(&Command::Get { key: key.into() })?,
            Outcome::Missing
        ));
    }
    Ok(())
}
