//! Bind a fixed writer and its disk to one archive. An initialized disk can
//! restart offline. Advertising an existing standalone disk requires one
//! create-only claim in R2 before the new configuration becomes active.
use super::*;

fn fixed_identity(db: &Database, id: Uuid, name: Option<&str>) -> Bytes {
    let mut identity = id.as_bytes().to_vec();
    identity.extend_from_slice(name.unwrap_or_default().as_bytes());
    let mut marker = id.as_bytes().to_vec();
    marker.extend(signature(db, b"fixed-writer", &identity));
    marker.into()
}

fn verify_identity(db: &Database, marker: &Bytes, name: Option<&str>) -> Result<Uuid> {
    let id = Uuid::from_slice(marker.get(..16).context("short fixed writer identity")?)?;
    ensure!(
        id.get_version_num() == 8 && *marker == fixed_identity(db, id, name),
        "invalid fixed writer identity or database name"
    );
    Ok(id)
}

pub(in crate::cluster) async fn fixed_archive_id(
    db: &Database,
    name: Option<&str>,
) -> Result<Option<Uuid>> {
    get_small(db, &db.prefix.child("fixed-initialized"))
        .await?
        .map(|marker| verify_identity(db, &marker, name))
        .transpose()
}

pub(in crate::cluster) async fn writer_proof(db: &Database, name: Option<&str>) -> Result<String> {
    let marker = get_small(db, &db.prefix.child("fixed-initialized"))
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

pub(in crate::cluster) async fn bind_stream(
    db: &Database,
    name: Option<&str>,
    proof: &str,
) -> Result<()> {
    ensure!(proof.len() == 96, "invalid archive proof length");
    let marker = Bytes::from(hex::decode(proof)?);
    let writer = verify_identity(db, &marker, name)?;
    if let Some(replica) = fixed_archive_id(db, name).await? {
        if replica != writer {
            return Err(WriterArchiveChanged { replica, writer }.into());
        }
        db.confirm_local_object(&db.prefix.child("fixed-initialized"))
            .await?;
        return Ok(());
    }
    immutable(db, &db.prefix.child("fixed-initialized"), marker)
        .await
        .context("replica archive identity differs from the writer")
}

pub(in crate::cluster) async fn bind_backup(
    db: &Database,
    archive: &Database,
    name: Option<&str>,
) -> Result<()> {
    let id = archive
        .read_owner()
        .await?
        .context("missing backup storage owner")?;
    ensure!(id.get_version_num() == 8, "not a fixed writer backup");
    ensure_archive(archive, name, false).await?;
    immutable(
        db,
        &db.prefix.child("fixed-initialized"),
        fixed_identity(db, id, name),
    )
    .await
    .context("replica archive identity differs from the backup")
}

async fn local_identity(
    authority: &Database,
    archive: &Database,
    name: Option<&str>,
) -> Result<Option<Uuid>> {
    ensure!(
        authority.key == archive.key && authority.prefix == archive.prefix,
        "fixed writer and archive must have the same key and storage prefix"
    );
    authority.claim_direct_storage().await?;
    fixed_archive_id(authority, name).await
}

async fn claim_archive(archive: &Database, name: Option<&str>) -> Result<Uuid> {
    let id = archive.claim_fixed_archive().await?;
    ensure_archive(archive, name, true).await?;
    Ok(id)
}

async fn reconcile(
    authority: &Database,
    archive: &Database,
    name: Option<&str>,
    id: Uuid,
) -> Result<()> {
    restore_archive(authority, archive, true).await?;
    immutable(
        authority,
        &authority.prefix.child("fixed-initialized"),
        fixed_identity(authority, id, name),
    )
    .await
}

pub(in crate::cluster) async fn prepare_fixed(
    authority: &Database,
    archive: &Database,
    name: Option<&str>,
) -> Result<()> {
    if local_identity(authority, archive, name).await?.is_some() {
        return Ok(());
    }
    let id = claim_archive(archive, name).await?;
    reconcile(authority, archive, name, id).await
}

/// Offline restore prepares the data, but only an explicitly configured writer
/// may start serving it. Record the configured identity in the archive first,
/// then cache the successful claim durably for same-disk offline restarts.
pub(in crate::cluster) async fn prepare_fixed_writer(
    authority: &Database,
    archive: &Database,
    name: Option<&str>,
    writer: &str,
) -> Result<()> {
    let id = match local_identity(authority, archive, name).await? {
        Some(id) => id,
        None => claim_archive(archive, name).await?,
    };
    let tag = |address: &str| {
        let mut identity = id.as_bytes().to_vec();
        identity.extend_from_slice(address.as_bytes());
        signature(authority, b"writer-address", &identity)
    };
    let expected = tag(writer);
    let standalone = tag("standalone");
    let local = authority.prefix.child("fixed-writer-address");
    let remote = archive_path(archive).child("writer-address");
    let advertised = archive_path(archive).child("advertised-writer");
    if let Some(stored) = get_small(authority, &local).await? {
        if stored != standalone {
            ensure!(
                stored == expected,
                "configured writer address differs from this disk"
            );
            return Ok(());
        }
        let pending = authority.prefix.child("fixed-advertise-to");
        match get_small(authority, &pending).await? {
            Some(address) => ensure!(
                address == expected,
                "disk is assigned to a different advertised writer"
            ),
            None if expected == standalone => return Ok(()),
            // Persist intent before updating R2. A crash between the two writes
            // must not let the disk resume standalone while migration is incomplete.
            None => immutable(authority, &pending, expected.clone()).await?,
        }
        let activated = authority.prefix.child("fixed-advertised");
        if let Some(stored) = get_small(authority, &activated).await? {
            ensure!(stored == expected, "advertised writer activation mismatch");
            return Ok(());
        }
        archive.verify_archive_storage(id).await?;
        ensure_archive(archive, name, false).await?;
        ensure!(
            get_small(archive, &remote).await? == Some(standalone),
            "original standalone writer binding changed"
        );
        immutable(archive, &advertised, expected.clone())
            .await
            .context("archive already has a different advertised writer")?;
        reconcile(authority, archive, name, id).await?;
        return immutable(authority, &activated, expected).await;
    }
    archive.verify_archive_storage(id).await?;
    ensure_archive(archive, name, false).await?;
    let bound = match get_small(archive, &remote).await? {
        Some(address) => address,
        None => {
            immutable(archive, &remote, expected.clone())
                .await
                .context("cannot bind archive to this writer")?;
            expected.clone()
        }
    };
    if bound == standalone {
        match get_small(archive, &advertised).await? {
            Some(address) => ensure!(
                address == expected,
                "restore requires the bound advertised writer address"
            ),
            None => ensure!(
                expected == standalone,
                "only the retained standalone writer disk can register its first advertised address"
            ),
        }
    } else {
        ensure!(
            bound == expected,
            "archive is bound to a different writer address"
        );
    }
    // A prepared disk may have sat offline, lost a race to bind this URL,
    // or crashed during activation. Only an activated disk can restart
    // without checking what reached the archive in the meantime.
    reconcile(authority, archive, name, id).await?;
    immutable(authority, &local, expected).await
}

#[cfg(test)]
mod tests;
