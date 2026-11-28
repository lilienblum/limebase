use super::super::{Command, Outcome, disk::Disk};
use super::*;
use openraft::{
    storage::RaftStateMachine,
    type_config::alias::{CommittedLeaderIdOf, LogIdOf, MembershipOf, StoredMembershipOf},
};

const GROUP: [u8; 32] = [2; 32];

fn meta(index: u64) -> SnapshotMetaOf<TypeConfig> {
    let id = |term, index| {
        LogIdOf::<TypeConfig>::new(CommittedLeaderIdOf::<TypeConfig>::new(term), index)
    };
    SnapshotMetaOf::<TypeConfig> {
        last_log_id: Some(id(4, index)),
        last_membership: StoredMembershipOf::<TypeConfig>::new(
            Some(id(0, 0)),
            MembershipOf::<TypeConfig>::new_with_defaults(vec![(1..=3).collect()], []),
        ),
    }
}

#[tokio::test]
#[ignore = "uses a 129 MiB state machine to cross the full HTTP frame limit"]
async fn lagging_voter_installs_a_snapshot_larger_than_the_rpc_limit() -> Result<()> {
    let meta = meta(6000);
    let mut writer = Writer::new(GROUP, &meta)?;
    let mut row = vec![0x77; 1024 * 1024];
    for n in 0..129u8 {
        row[0] = n;
        writer.push(&format!("workspace/{n}"), u64::from(n) + 1, &row)?;
    }
    let source = writer.finish()?;
    assert!(source.len().await? > super::super::MAX_MESSAGE_BYTES as u64);
    let mut dest = tempfile::tempfile()?;
    let mut offset = 0;
    let size = source.len().await?;
    while offset < size {
        let length = (size - offset).min(256 * 1024) as usize;
        dest.write_all(&source.read_chunk(offset, length).await?)?;
        offset += length as u64;
    }
    let dir = tempfile::tempdir()?;
    let mut follower = Disk::open(dir.path(), 2, GROUP, true, 3)?;
    follower
        .install_snapshot(&meta, SnapshotFile::new(dest))
        .await?;
    drop(follower);
    let mut follower = Disk::open(dir.path(), 2, GROUP, false, 3)?;
    assert_eq!(follower.applied_state().await?.0, meta.last_log_id);
    let Outcome::Object(obj) = follower.query(&Command::Get {
        key: "workspace/128".into(),
    })?
    else {
        anyhow::bail!("last snapshot object missing")
    };
    assert_eq!(obj.version, 129);
    assert_eq!(obj.value, row);
    Ok(())
}

#[tokio::test]
async fn truncated_corrupt_reordered_and_metadata_mismatched_files_leave_applied_state_intact()
-> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut disk = Disk::open(dir.path(), 1, GROUP, true, 3)?;
    let initial = meta(10);
    let mut writer = Writer::new(GROUP, &initial)?;
    writer.push("old", 10, b"cart")?;
    disk.install_snapshot(&initial, writer.finish()?).await?;
    let next = meta(20);
    let mut writer = Writer::new(GROUP, &next)?;
    writer.push("a", 11, &[5; 100])?;
    writer.push("b", 12, &[6; 100])?;
    let src = writer.finish()?;
    let bytes = src.read_chunk(0, src.len().await? as usize).await?;
    let mut corrupt = bytes.clone();
    corrupt[15] ^= 1;
    let len = u32::from_le_bytes(bytes[..4].try_into()?) as usize + 4;
    let mut reordered = bytes.clone();
    reordered[..len * 2].rotate_left(len);
    for (candidate, contents) in [
        (next.clone(), &bytes[..bytes.len() - 1]),
        (next.clone(), &corrupt),
        (next.clone(), &reordered),
        (meta(21), &bytes),
    ] {
        let mut file = tempfile::tempfile()?;
        file.write_all(contents)?;
        assert!(
            disk.install_snapshot(&candidate, SnapshotFile::new(file))
                .await
                .is_err()
        );
        assert_eq!(disk.applied_state().await?.0, initial.last_log_id);
        assert_eq!(disk.get_current_snapshot().await?.unwrap().meta, initial);
        assert!(matches!(
            disk.query(&Command::Get { key: "old".into() })?,
            Outcome::Object(_)
        ));
        assert!(matches!(
            disk.query(&Command::Get { key: "a".into() })?,
            Outcome::Missing
        ));
    }
    disk.install_snapshot(&next, src).await?;
    assert_eq!(disk.applied_state().await?.0, next.last_log_id);
    assert!(matches!(
        disk.query(&Command::Get { key: "old".into() })?,
        Outcome::Missing
    ));
    Ok(())
}
