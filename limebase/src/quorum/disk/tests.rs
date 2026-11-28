use super::super::Condition;
use super::*;
use raft::eraftpb::HardState;
use redb::ReadableTableMetadata;

fn entry(index: u64, term: u64, condition: Condition) -> Result<Entry> {
    let command = Command::Put {
        key: "order".into(),
        value: vec![term as u8],
        condition,
    };
    Ok(Entry {
        index,
        term,
        data: postcard::to_allocvec(&(Uuid::new_v4(), command))?,
        ..Default::default()
    })
}

#[test]
fn restart_keeps_vote_committed_objects_and_replaces_only_uncommitted_suffix() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let d = Disk::open(dir.path(), 2, [7; 32], true, 3)?;
    let e1 = entry(1, 1, Condition::Absent)?;
    let orphan = entry(2, 1, Condition::Any)?;
    let hard = HardState {
        term: 1,
        vote: 1,
        commit: 1,
    };
    d.persist(&[e1.clone(), orphan], Some(&hard), &Snapshot::default())?;
    assert!(matches!(
        d.apply(std::slice::from_ref(&e1), None)?[0].1,
        Outcome::Stored(1)
    ));
    drop(d);
    let d = Disk::open(dir.path(), 2, [7; 32], false, 3)?;
    assert_eq!(d.initial_state()?.hard_state, hard);
    let replacement = entry(2, 2, Condition::Version(1))?;
    d.persist(
        std::slice::from_ref(&replacement),
        Some(&HardState {
            term: 2,
            vote: 3,
            commit: 2,
        }),
        &Snapshot::default(),
    )?;
    assert!(matches!(
        d.apply(&[replacement], None)?[0].1,
        Outcome::Stored(2)
    ));
    assert!(d.persist(&[e1], None, &Snapshot::default()).is_err());
    drop(d);
    assert!(Disk::open(dir.path(), 1, [7; 32], false, 3).is_err());
    assert!(Disk::open(dir.path(), 2, [9; 32], false, 3).is_err());
    let restored = Disk::open(dir.path(), 2, [7; 32], false, 3)?;
    let Outcome::Object(obj) = restored.query(&Command::Get {
        key: "order".into(),
    })?
    else {
        panic!("missing")
    };
    assert_eq!((obj.version, obj.value), (2, vec![2]));
    Ok(())
}

#[test]
fn log_compaction_keeps_the_suffix_of_an_active_snapshot() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let disk = Disk::open(dir.path(), 1, [6; 32], true, 3)?;
    let first = (1..=COMPACT_INTERVAL)
        .map(|i| entry(i, 1, Condition::Any))
        .collect::<Result<Vec<_>>>()?;
    let mut hard = HardState {
        term: 1,
        vote: 1,
        commit: COMPACT_INTERVAL,
    };
    disk.persist(&first, Some(&hard), &Snapshot::default())?;
    disk.apply(&first, None)?;
    let (snap, spool) = disk.build_snapshot()?;
    *disk.export.lock().unwrap() = Export::Ready(Box::new(snap), spool);
    disk.snapshot(0, 2)?;
    let tail = (COMPACT_INTERVAL + 1..=2 * COMPACT_INTERVAL)
        .map(|i| entry(i, 1, Condition::Any))
        .collect::<Result<Vec<_>>>()?;
    hard.commit = 2 * COMPACT_INTERVAL;
    disk.persist(&tail, Some(&hard), &Snapshot::default())?;
    disk.apply(&tail, None)?;
    assert_eq!(disk.first_index()?, COMPACT_INTERVAL + 1);
    // Follower may already have uncommitted entries above applied. Never
    // compact one of those even if its replication index is farther ahead.
    disk.matched(2, hard.commit + 10);
    assert_eq!(disk.compact_through(hard.commit), hard.commit);
    disk.apply(&[], Some(hard.commit))?;
    assert_eq!(disk.first_index()?, 2 * COMPACT_INTERVAL + 1);
    Ok(())
}

#[test]
fn power_cut_after_application_replays_the_stable_committed_prefix() -> Result<()> {
    // A child process exits without dropping redb. On recovery the object map
    // and applied cursor may roll back together, while the committed log stays.
    const CHILD_DIR: &str = "LIMEBASE_TEST_RAFT_POWER_CUT_DIRECTORY";
    if let Some(path) = std::env::var_os(CHILD_DIR) {
        let disk = Disk::open(Path::new(&path), 1, [7; 32], true, 3)?;
        let e = entry(1, 1, Condition::Absent)?;
        let hard = HardState {
            term: 1,
            vote: 1,
            commit: 1,
        };
        disk.persist(std::slice::from_ref(&e), Some(&hard), &Snapshot::default())?;
        assert!(matches!(disk.apply(&[e], None)?[0].1, Outcome::Stored(1)));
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
    let disk = Disk::open(dir.path(), 1, [7; 32], false, 3)?;
    let commit = disk.initial_state()?.hard_state.commit;
    assert_eq!(commit, 1);
    let entries = disk.entries(
        disk.applied()? + 1,
        commit + 1,
        None,
        GetEntriesContext::empty(false),
    )?;
    disk.apply(&entries, None)?;
    let Outcome::Object(order) = disk.query(&Command::Get {
        key: "order".into(),
    })?
    else {
        panic!("acknowledged order missing")
    };
    assert_eq!((order.version, order.value), (1, vec![1]));
    Ok(())
}

#[test]
fn snapshot_replaces_state_and_keeps_conditional_versions_across_compaction() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let follower = tempfile::tempdir()?;
    let src = Disk::open(dir.path(), 1, [3; 32], true, 3)?;
    let target = Disk::open(follower.path(), 2, [3; 32], true, 3)?;
    let entries = (1..=COMPACT_INTERVAL)
        .map(|i| entry(i, 1, Condition::Any))
        .collect::<Result<Vec<_>>>()?;
    let hs = HardState {
        term: 1,
        vote: 1,
        commit: COMPACT_INTERVAL,
    };
    src.persist(&entries, Some(&hs), &Snapshot::default())?;
    src.apply(&entries, None)?;
    assert_eq!(src.first_index()?, COMPACT_INTERVAL + 1);
    let (snap, file) = src.build_snapshot()?;
    target.install(Some(file));
    target.persist(&[], Some(&hs), &snap)?;
    assert_eq!(target.applied()?, COMPACT_INTERVAL);
    let e = entry(
        COMPACT_INTERVAL + 1,
        1,
        Condition::Version(COMPACT_INTERVAL),
    )?;
    let next = HardState {
        commit: e.index,
        ..hs
    };
    target.persist(std::slice::from_ref(&e), Some(&next), &Snapshot::default())?;
    assert!(matches!(target.apply(&[e],None)?[0].1,Outcome::Stored(n) if n==COMPACT_INTERVAL+1));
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

#[test]
fn restored_blob_can_claim_pending_parts_and_reclaim_only_unowned_bytes() -> Result<()> {
    let src_dir = tempfile::tempdir()?;
    let dst_dir = tempfile::tempdir()?;
    let src = Disk::open(src_dir.path(), 1, [7; 32], true, 3)?;
    let dst = Disk::open(dst_dir.path(), 2, [7; 32], true, 3)?;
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
    let entries = commands
        .into_iter()
        .enumerate()
        .map(|(i, cmd)| -> Result<_> {
            Ok(Entry {
                index: i as u64 + 1,
                term: 1,
                data: postcard::to_allocvec(&(Uuid::new_v4(), cmd))?,
                ..Default::default()
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let hard = HardState {
        term: 1,
        vote: 1,
        commit: entries.len() as u64,
    };
    src.persist(&entries, Some(&hard), &Snapshot::default())?;
    src.apply(&entries, None)?;
    let (snap, file) = src.build_snapshot()?;
    dst.install(Some(file));
    dst.persist(&[], Some(&hard), &snap)?;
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
        let out = mutate(&tx, index, cmd)?;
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
        mutate(&tx, index, Command::Stage { value: vec![5] })?;
    }
    let publish = || Command::Assemble {
        key: "stale".into(),
        condition: Condition::Absent,
        parts: vec![2],
    };
    assert!(matches!(
        mutate(&tx, blob::STAGING_WINDOW + 2, publish())?,
        Outcome::Missing
    ));
    {
        let objects = tx.open_table(OBJECTS)?;
        assert!(objects.get("!part/00000000000000000001")?.is_none());
        assert!(objects.get("!part/00000000000000000002")?.is_some());
    }
    assert!(matches!(
        mutate(&tx, blob::STAGING_WINDOW + 3, publish())?,
        Outcome::Missing
    ));
    assert_eq!(tx.open_table(OBJECTS)?.len()?, 0);
    tx.commit()?;
    Ok(())
}
