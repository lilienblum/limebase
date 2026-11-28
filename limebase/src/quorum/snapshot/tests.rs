use super::*;

#[test]
#[ignore = "uses a 129 MiB state machine to cross the full HTTP frame limit"]
fn lagging_voter_installs_a_snapshot_larger_than_the_rpc_limit() -> Result<()> {
    use super::super::{Command, Outcome};
    use raft::eraftpb::{ConfState, HardState};
    let mut writer = Writer::new()?;
    let mut row = vec![0x77; 1024 * 1024];
    for n in 0..129u8 {
        row[0] = n;
        writer.push(&format!("workspace/{n}"), n as u64 + 1, &row)?;
    }
    let source = writer.finish();
    assert!(source.descriptor.length > super::super::MAX_MESSAGE_BYTES as u64);
    let mut msg = Message {
        from: 1,
        to: 2,
        ..Default::default()
    };
    msg.set_msg_type(MessageType::MsgSnapshot);
    msg.mut_snapshot().data = postcard::to_allocvec(&source.descriptor)?;
    msg.mut_snapshot().mut_metadata().term = 4;
    msg.mut_snapshot().mut_metadata().index = 6000;
    msg.mut_snapshot()
        .mut_metadata()
        .set_conf_state(ConfState::from((vec![1, 2, 3], Vec::<u64>::new())));
    let encoded = msg.write_to_bytes()?;
    let inbox = Inbox::default();
    let dir = tempfile::tempdir()?;
    let follower = Disk::open(dir.path(), 2, [2; 32], true, 3)?;
    let mut offset = 0;
    let mut buf = vec![0; CHUNK];
    while offset < source.descriptor.length {
        let bytes = (source.descriptor.length - offset).min(CHUNK as u64) as usize;
        source.read_chunk(offset, &mut buf[..bytes])?;
        let part = postcard::to_allocvec(&Fragment {
            message: &encoded,
            offset,
            data: &buf[..bytes],
        })?;
        let ready = inbox.push(&part, |_| Ok(()))?;
        offset += bytes as u64;
        if offset == source.descriptor.length {
            let (msg, spool) = ready.context("last chunk failed to complete snapshot")?;
            follower.install(Some(spool));
            follower.persist(
                &[],
                Some(&HardState {
                    term: 4,
                    vote: 1,
                    commit: 6000,
                }),
                msg.get_snapshot(),
            )?;
        } else {
            assert!(ready.is_none());
        }
    }
    assert_eq!(follower.applied()?, 6000);
    let Outcome::Object(obj) = follower.query(&Command::Get {
        key: "workspace/128".into(),
    })?
    else {
        panic!("last snapshot object missing")
    };
    assert_eq!(obj.version, 129);
    assert_eq!(obj.value, row);
    Ok(())
}

#[test]
fn incomplete_reordered_and_corrupt_chunks_never_install_a_snapshot() -> Result<()> {
    let expected = vec![27u8; CHUNK + 100];
    let mut writer = Writer::new()?;
    writer.push("cart", 8129, &expected)?;
    let src = writer.finish();
    let mut msg = Message::default();
    msg.set_msg_type(MessageType::MsgSnapshot);
    msg.from = 1;
    msg.to = 2;
    msg.mut_snapshot().data = postcard::to_allocvec(&src.descriptor)?;
    let msg = msg.write_to_bytes()?;
    let mut data = vec![0; src.descriptor.length as usize];
    src.read_chunk(0, &mut data)?;
    let inbox = Inbox::default();
    let push = |offset: usize, data: &[u8]| {
        inbox.push(
            &postcard::to_allocvec(&Fragment {
                message: &msg,
                offset: offset as u64,
                data,
            })?,
            |_| Ok(()),
        )
    };
    assert!(push(CHUNK, &data[CHUNK..]).is_err());
    assert!(push(0, &data[..CHUNK])?.is_none());
    assert!(push(CHUNK - 1, &data[CHUNK..]).is_err());
    let mut corrupt = data[CHUNK..].to_vec();
    corrupt[0] ^= 1;
    assert!(push(CHUNK, &corrupt).is_err());
    assert!(push(0, &data[..CHUNK])?.is_none());
    let (_, received) = push(CHUNK, &data[CHUNK..])?.context("missing snapshot")?;
    let mut rows = 0;
    received.apply(|key, version, value| {
        assert_eq!((key, version, value), ("cart", 8129, expected.as_slice()));
        rows += 1;
        Ok(())
    })?;
    assert_eq!(rows, 1);
    Ok(())
}
