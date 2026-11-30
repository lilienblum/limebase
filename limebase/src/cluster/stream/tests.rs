use super::*;
use object_store::{memory::InMemory, path::Path};

fn database() -> Database {
    Database::new(Arc::new(InMemory::new()), Path::from("notes"), [9; 32])
}

// Split an HTTP body at a byte boundary of our choosing. The first chunk
// can end inside a prefix or frame, or contain parts of multiple frames.
fn reader(bytes: Bytes, split: usize) -> FrameReader {
    FrameReader {
        reply: axum::http::Response::new(bytes.slice(split..)).into(),
        buffered: bytes.slice(..split),
    }
}

#[tokio::test]
async fn stream_handles_split_and_coalesced_frames_and_heartbeats() -> Result<()> {
    let db = database();
    let first = db.execute("CREATE TABLE t(value INTEGER)", ()).await?;
    let second = db.execute("INSERT INTO t VALUES (1)", ()).await?;
    let mut wire = vec![0; 8];
    let change = db.change_after(None).await?.unwrap();
    let first_chunks = change.into_stream_chunks();
    let first_raw = Bytes::from(first_chunks[1..].concat());
    wire.extend_from_slice(&first_chunks.concat());
    let second_offset = wire.len();
    let change = db.change_after(Some(first)).await?.unwrap();
    wire.extend_from_slice(&change.into_stream_chunks().concat());
    let wire = Bytes::from(wire);

    // Fragment the heartbeat, each length, authentication tag, raw frame
    // and the boundary between frames. Exercise the real durable cursor.
    for split in [
        0,
        1,
        8,
        9,
        17,
        47,
        48,
        49,
        second_offset - 1,
        second_offset,
        second_offset + 4,
        second_offset + 20,
        second_offset + 65,
        wire.len(),
    ] {
        let mut replica = ReadReplica::open(database()).await?;
        let mut incoming = reader(wire.clone(), split);
        assert!(incoming.next(&replica).await?.is_none());
        let frame = incoming.next(&replica).await?.unwrap();
        assert_eq!(frame, first_raw);
        assert_eq!(replica.apply(frame).await?, first);
        let frame = incoming.next(&replica).await?.unwrap();
        assert_eq!(replica.apply(frame).await?, second);
        assert!(incoming.next(&replica).await.is_err());
    }
    Ok(())
}

#[tokio::test]
async fn a_large_authenticated_length_needs_only_the_local_replica() -> Result<()> {
    let replica = ReadReplica::open(database()).await?;
    // Independent wire test vector for key [9; 32], prefix "notes",
    // no predecessor and a raw length of 64 MiB + 1.
    let length = 64 * 1024 * 1024 + 1_u64;
    let tag = [
        0xe0, 0x4a, 0x86, 0x0f, 0xc8, 0xe6, 0xec, 0x72, 0xb5, 0x19, 0x4f, 0x93, 0x5a, 0x74, 0x43,
        0x58, 0xa4, 0x34, 0xf2, 0xf7, 0x6a, 0x4d, 0xe7, 0xad, 0x36, 0xd4, 0x74, 0xfa, 0x0c, 0x5e,
        0x93, 0x60,
    ];
    let mut header = length.to_be_bytes().to_vec();
    header.extend_from_slice(&tag);
    let mut incoming = FrameReader {
        buffered: header.into(),
        reply: axum::http::Response::new(vec![0_u8; length as usize]).into(),
    };
    let raw = incoming.next(&replica).await?.unwrap();
    assert_eq!(raw.len(), length as usize);
    Ok(())
}

#[tokio::test]
async fn invalid_length_proofs_and_truncation_preserve_the_cursor() -> Result<()> {
    let publisher = database();
    let first = publisher
        .execute("CREATE TABLE t(value INTEGER)", ())
        .await?;
    let change = publisher.change_after(None).await?.unwrap();
    let length = change.encoded_len() as u64;
    let [header, record, payload] = change.clone().into_stream_chunks();
    let mut replica = ReadReplica::open(database()).await?;
    for invalid in [length - 1, length + 1, 128 * 1024 * 1024, u64::MAX] {
        let mut wire = header.to_vec();
        wire[..8].copy_from_slice(&invalid.to_be_bytes());
        let error = reader(wire.into(), 0)
            .next(&replica)
            .await
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("unauthenticated") || error.contains("addressable"),
            "{error}"
        );
    }
    let mut bad_tag = header.to_vec();
    bad_tag[8] ^= 1;
    assert!(reader(bad_tag.into(), 0).next(&replica).await.is_err());
    let partial = [header.clone(), record, payload.slice(..payload.len() - 1)].concat();
    assert!(reader(partial.into(), 5).next(&replica).await.is_err());
    assert_eq!(replica.position(), None);
    for wrong in [
        Database::new(Arc::new(InMemory::new()), Path::from("other"), [9; 32]),
        Database::new(Arc::new(InMemory::new()), Path::from("notes"), [0; 32]),
    ] {
        assert!(
            ReadReplica::open(wrong)
                .await?
                .verify_stream_length(length, &header[8..])
                .is_err()
        );
    }
    assert_eq!(replica.apply_change(change).await?, first);
    assert!(replica.verify_stream_length(length, &header[8..]).is_err());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_heartbeat_discovers_an_independent_publication_and_drains_its_successors() -> Result<()>
{
    let root = tempfile::tempdir()?;
    let cluster = Cluster::open_configured(
        database(),
        ClusterConfig::new(Url::parse("http://writer/")?, root.path(), "peers"),
    )?;
    let state = &cluster.0.state;
    tokio::time::timeout(
        Duration::from_secs(5),
        state.prepared.subscribe().wait_for(|ready| *ready),
    )
    .await??;
    let writer = state.writer_db().context("expected writer")?;
    let mut feed = Feed {
        state: Arc::downgrade(state),
        position: state.position.subscribe(),
        publications: writer.subscribe_publications(),
        after: None,
    };
    assert!(feed.pending(true).await?.is_none());

    // Same authorized disk and publication gate, independent notification source.
    let mut independent = writer.clone();
    independent.publications = database().publications;
    let first = independent
        .execute("CREATE TABLE events(n INTEGER)", ())
        .await?;
    let second = independent
        .execute("INSERT INTO events VALUES (42)", ())
        .await?;
    assert_eq!(writer.attempted_revision(), 0);
    assert!(feed.pending(false).await?.is_none());
    let discovered = feed
        .pending(true)
        .await?
        .expect("heartbeat found the first slot");
    assert_eq!(discovered.receipt(), first);
    feed.encode(Some(discovered));
    let next = tokio::time::timeout(Duration::from_secs(1), feed.next()).await??;
    assert_eq!(next.unwrap().receipt(), second);
    Ok(())
}
