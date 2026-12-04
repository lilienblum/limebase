//! Bind a fixed writer and its disk to one verified archive.
use super::*;

pub(in crate::cluster) fn fixed_identity(db: &Database, id: Uuid, name: Option<&str>) -> Bytes {
    let mut identity = id.as_bytes().to_vec();
    identity.extend_from_slice(name.unwrap_or_default().as_bytes());
    let mut marker = id.as_bytes().to_vec();
    marker.extend(signature(db, b"fixed-native-v1", &identity));
    marker.into()
}

fn verify_identity(db: &Database, marker: &Bytes, name: Option<&str>) -> Result<Uuid> {
    let id = Uuid::from_slice(marker.get(..16).context("short fixed writer identity")?)?;
    ensure!(
        id.get_version_num() == 4 && *marker == fixed_identity(db, id, name),
        "invalid fixed writer identity or database name"
    );
    Ok(id)
}

pub(in crate::cluster) async fn fixed_archive_id(
    db: &Database,
    name: Option<&str>,
) -> Result<Option<Uuid>> {
    get_small(db, &db.prefix.clone().join("fixed-initialized"))
        .await?
        .map(|marker| verify_identity(db, &marker, name))
        .transpose()
}

pub(in crate::cluster) async fn writer_proof(db: &Database, name: Option<&str>) -> Result<String> {
    let marker = get_small(db, &db.prefix.clone().join("fixed-initialized"))
        .await?
        .context("writer archive identity unavailable")?;
    verify_identity(db, &marker, name)?;
    Ok(hex::encode(marker))
}

#[derive(Debug, thiserror::Error)]
#[error("configured writer reported archive {writer}, replica is bound to {replica}")]
pub(in crate::cluster) struct WriterArchiveChanged {
    replica: Uuid,
    writer: Uuid,
}

pub(in crate::cluster) fn verify_stream_proof(
    db: &Database,
    name: Option<&str>,
    proof: &str,
) -> Result<(Uuid, Bytes)> {
    ensure!(proof.len() == 96, "invalid archive proof length");
    let marker = Bytes::from(hex::decode(proof)?);
    let writer = verify_identity(db, &marker, name)?;
    Ok((writer, marker))
}

pub(in crate::cluster) async fn bind_stream(
    db: &Database,
    name: Option<&str>,
    proof: &str,
) -> Result<Uuid> {
    let (writer, marker) = verify_stream_proof(db, name, proof)?;
    if let Some(replica) = fixed_archive_id(db, name).await? {
        if replica != writer {
            return Err(WriterArchiveChanged { replica, writer }.into());
        }
        db.confirm_local_object(&db.prefix.clone().join("fixed-initialized"))
            .await?;
        return Ok(writer);
    }
    if let Err(error) = immutable(db, &db.prefix.clone().join("fixed-initialized"), marker).await {
        // An archive read can bind this disk between the initial GET and the
        // create-only publication. Report an authenticated fork immediately.
        if let Some(replica) = fixed_archive_id(db, name).await?
            && replica != writer
        {
            return Err(WriterArchiveChanged { replica, writer }.into());
        }
        return Err(error.context("persisting the writer archive identity"));
    }
    Ok(writer)
}
