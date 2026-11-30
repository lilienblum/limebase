//! Bind a fixed writer and its disk to one archive. An initialized disk can
//! restart offline. Advertising an existing standalone disk requires one
//! create-only claim in R2 before the new configuration becomes active.
use super::*;

pub(in crate::cluster) fn fixed_identity(db: &Database, id: Uuid, name: Option<&str>) -> Bytes {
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
    granted_archive: Option<Uuid>,
    proof: &str,
) -> Result<Uuid> {
    let (writer, marker) = verify_stream_proof(db, name, proof)?;
    if let Some(replica) = granted_archive
        && replica != writer
    {
        return Err(WriterArchiveChanged { replica, writer }.into());
    }
    if let Some(replica) = fixed_archive_id(db, name).await? {
        if replica != writer {
            return Err(WriterArchiveChanged { replica, writer }.into());
        }
        db.confirm_local_object(&db.prefix.child("fixed-initialized"))
            .await?;
        return Ok(writer);
    }
    if let Err(error) = immutable(db, &db.prefix.child("fixed-initialized"), marker).await {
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

pub(in crate::cluster) async fn bind_backup(
    db: &Database,
    archive: &Database,
    name: Option<&str>,
    writer: &str,
) -> Result<Option<(Uuid, crate::Receipt)>> {
    let (id, tip) = verified_read_tip(db, archive, name, writer, true).await?;
    Ok(tip.map(|record| (id, record.receipt)))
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

// An empty writer disk may create a database. It can never resume an existing
// writer merely by reusing its URL. Keep the proposed bootstrap UUID on disk
// before the create-only R2 request so a lost response can be retried safely.
async fn initialize_archive(
    disk: &Database,
    archive: &Database,
    name: Option<&str>,
) -> Result<Uuid> {
    let intent = disk.prefix.child("fixed-bootstrap");
    let id = match get_small(disk, &intent).await? {
        Some(marker) => {
            let id = verify_identity(disk, &marker, name)?;
            disk.confirm_local_object(&intent).await?;
            id
        }
        None => {
            let id = uuid::Builder::from_custom_bytes(*Uuid::new_v4().as_bytes()).into_uuid();
            immutable(disk, &intent, fixed_identity(disk, id, name)).await?;
            id
        }
    };
    ensure!(
        archive.claim_fixed_owner(id).await? == id,
        "existing backup requires explicit writer recovery after fencing the previous writer"
    );
    ensure_archive(archive, name, true).await?;
    Ok(id)
}

async fn reconcile(
    authority: &Database,
    archive: &Database,
    name: Option<&str>,
    id: Uuid,
) -> Result<bool> {
    let verified_empty = restore_archive(authority, archive).await?.is_none();
    immutable(
        authority,
        &authority.prefix.child("fixed-initialized"),
        fixed_identity(authority, id, name),
    )
    .await?;
    Ok(verified_empty)
}

/// Bootstrap binds the configured writer in the archive, then records its claim
/// on disk for same-disk offline restarts.
/// Returns true only if this startup verified an empty archive and local journal.
pub(in crate::cluster) async fn prepare_fixed_writer(
    authority: &Database,
    archive: &Database,
    name: Option<&str>,
    writer: &str,
) -> Result<bool> {
    let local_id = local_identity(authority, archive, name).await?;
    let id = match local_id {
        Some(id) => id,
        None => initialize_archive(authority, archive, name).await?,
    };
    let expected = address_tag(authority, id, writer);
    let standalone = address_tag(authority, id, "standalone");
    let local = authority.prefix.child("fixed-writer-address");
    let remote = archive_path(archive).child("writer-address");
    let advertised = archive_path(archive).child("advertised-writer");
    if let Some(stored) = get_small(authority, &local).await? {
        verify_local_journal(authority).await?;
        if stored != standalone {
            ensure!(
                stored == expected,
                "configured writer address differs from this disk"
            );
            return Ok(false);
        }
        let pending = authority.prefix.child("fixed-advertise-to");
        let intent = get_small(authority, &pending).await?;
        match intent.as_ref() {
            Some(address) => ensure!(
                address == &expected,
                "disk is assigned to a different advertised writer"
            ),
            None if expected == standalone => return Ok(false),
            None => (),
        }
        let activated = authority.prefix.child("fixed-advertised");
        if let Some(stored) = get_small(authority, &activated).await? {
            ensure!(stored == expected, "advertised writer activation mismatch");
            return Ok(false);
        }
        archive.verify_archive_storage(id).await?;
        ensure_archive(archive, name, false).await?;
        let bound = get_small(archive, &remote)
            .await?
            .context("archive has no writer binding")?;
        if bound == standalone {
            ensure!(
                get_small(archive, &advertised)
                    .await?
                    .is_none_or(|address| address == expected),
                "archive already has a different advertised writer"
            );
        } else {
            // A fenced restore can bring an advertised database up as standalone.
            ensure!(
                bound == expected,
                "archive is bound to a different writer address"
            );
        }
        if intent.is_none() {
            // A definite rejection is safe to undo. Persist intent just before the
            // first possible remote mutation, so a lost reply still fences the disk.
            immutable(authority, &pending, expected.clone()).await?;
        }
        if bound == standalone {
            immutable(archive, &advertised, expected.clone())
                .await
                .context("archive already has a different advertised writer")?;
        }
        let empty = reconcile(authority, archive, name, id).await?;
        immutable(authority, &activated, expected).await?;
        return Ok(empty);
    }
    if local_id.is_some() {
        // An interrupted activation can leave an initialized, unbound disk.
        // A fresh bootstrap already checked the remote identity above.
        archive.verify_archive_storage(id).await?;
        ensure_archive(archive, name, false).await?;
    }
    let bound = match get_small(archive, &remote).await? {
        Some(address) => address,
        None => {
            immutable(archive, &remote, expected.clone())
                .await
                .context("cannot bind archive to this writer")?;
            expected.clone()
        }
    };
    verify_bound_address(archive, &bound, &standalone, &expected).await?;
    // A prepared disk may have sat offline, lost a race to bind this URL,
    // or crashed during activation. Only an activated disk can restart
    // without checking what reached the archive in the meantime.
    let empty = reconcile(authority, archive, name, id).await?;
    immutable(authority, &local, expected).await?;
    Ok(empty)
}

/// The old writer's durable grant replaces the bootstrap address claim. Only
/// local storage is touched, including when a promoted writer restarts offline.
pub(in crate::cluster) async fn prepare_transferred_writer(
    disk: &Database,
    grant: &crate::cluster::WriterGrant,
    name: Option<&str>,
) -> Result<()> {
    disk.claim_direct_storage().await?;
    ensure!(
        fixed_archive_id(disk, name).await? == Some(grant.archive_id),
        "grant belongs to a different archive"
    );
    match disk
        .store
        .head(&disk.prefix.child("fixed-replica-conflict"))
        .await
    {
        Ok(_) => anyhow::bail!("replica has a known conflicting history; reseed before promotion"),
        Err(object_store::Error::NotFound { .. }) => (),
        Err(error) => return Err(error.into()),
    }
    verify_local_journal(disk).await?;
    if let Some(receipt) = grant.receipt {
        ensure!(
            disk.receipt_at(receipt.revision).await? == Some(receipt),
            "local journal is missing the handoff receipt"
        );
    }
    if disk.committed_head().await?.is_some() {
        let tx = disk.begin().await?;
        let mut rows = tx.query("SELECT count(*) FROM sqlite_schema", ()).await?;
        ensure!(
            rows.next().await?.is_some(),
            "handoff snapshot is unreadable"
        );
    }
    Ok(())
}

/// The caller has fenced every old writer and supplied a new, locked, empty
/// destination. Validate the existing archive; this operation never claims one.
pub(in crate::cluster) async fn restore_fenced_writer(
    disk: &Database,
    archive: &Database,
    name: Option<&str>,
    writer: &str,
    source_id: Option<Uuid>,
) -> Result<()> {
    let id = archive
        .read_owner()
        .await?
        .context("missing backup storage owner")?;
    ensure!(id.get_version_num() == 8, "invalid backup storage owner");
    ensure!(
        source_id.is_none_or(|source| source == id),
        "replica and archive have different identities"
    );
    ensure_archive(archive, name, false).await?;
    disk.claim_direct_storage().await?;
    reconcile(disk, archive, name, id).await?;
    immutable(
        disk,
        &disk.prefix.child("fixed-writer-address"),
        address_tag(disk, id, writer),
    )
    .await
}

fn address_tag(db: &Database, id: Uuid, address: &str) -> Bytes {
    let mut identity = id.as_bytes().to_vec();
    identity.extend_from_slice(address.as_bytes());
    signature(db, b"writer-address", &identity)
}

async fn verify_bound_address(
    archive: &Database,
    bound: &Bytes,
    standalone: &Bytes,
    expected: &Bytes,
) -> Result<()> {
    if bound == standalone {
        match get_small(archive, &archive_path(archive).child("advertised-writer")).await? {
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
    Ok(())
}

// A read accelerator is disposable. The live owner and bootstrap writer, and
// the existing disk binding, remain authoritative even when a valid signed
// snapshot from another archive was copied into this prefix.
pub(in crate::cluster) async fn read_binding(
    disk: &Database,
    archive: &Database,
    name: Option<&str>,
    writer: &str,
) -> Result<Uuid> {
    ensure!(
        disk.key == archive.key && disk.prefix == archive.prefix,
        "disk and archive must have the same key and storage prefix"
    );
    let local_id = fixed_archive_id(disk, name).await?;
    let owner = async {
        archive
            .read_owner()
            .await?
            .context("missing backup storage owner")
    };
    let address = async {
        // A retained replica follows its archive across writer handoffs. Only
        // a first archive-only read requires the original bootstrap address.
        if local_id.is_some() {
            return Ok(None);
        }
        Ok(Some(
            get_small(archive, &archive_path(archive).child("writer-address"))
                .await?
                .context("archive has no activated writer")?,
        ))
    };
    let (id, (), bound) = tokio::try_join!(owner, ensure_archive(archive, name, false), address)?;
    ensure!(id.get_version_num() == 8, "invalid backup storage owner");
    ensure!(
        local_id.is_none_or(|local| local == id),
        "disk is bound to a different archive"
    );
    if let Some(bound) = bound {
        let expected = address_tag(archive, id, writer);
        let standalone = address_tag(archive, id, "standalone");
        if let Err(original) = verify_bound_address(archive, &bound, &standalone, &expected).await
            && !crate::cluster::discovery::was_selected(archive, name, id, writer).await?
        {
            return Err(original);
        }
    }
    Ok(id)
}

pub(in crate::cluster) async fn bind_read_disk(
    disk: &Database,
    name: Option<&str>,
    id: Uuid,
) -> Result<()> {
    // Serialize first use with bind_stream's create-only local marker. A
    // simultaneously reachable peer may carry a different archive UUID.
    immutable(
        disk,
        &disk.prefix.child("fixed-initialized"),
        fixed_identity(disk, id, name),
    )
    .await
    .context("replica archive identity differs from the backup")
}

/// Inspect an activated archive without claiming a destination or making a
/// partially restored writer eligible for SQL. Restore and replay always use
/// the canonical durable watermark.
pub(in crate::cluster) async fn verified_read_tip(
    disk: &Database,
    archive: &Database,
    name: Option<&str>,
    writer: &str,
    bind_replica: bool,
) -> Result<(Uuid, Option<Record>)> {
    let id = read_binding(disk, archive, name, writer).await?;
    let tip = archive.confirmed_snapshot_tip().await?;
    if bind_replica && tip.is_some() {
        bind_read_disk(disk, name, id).await?;
    }
    Ok((id, tip))
}

/// A replica may serve any confirmed snapshot covering its read fence. With
/// no suitable index, use the ordinary archive discovery and verification.
pub(in crate::cluster) async fn verified_read_snapshot(
    disk: &Database,
    archive: &Database,
    name: Option<&str>,
    writer: &str,
    bind_replica: bool,
    minimum: u64,
) -> Result<(Uuid, Record, Option<History>)> {
    let (binding, index) = tokio::join!(
        read_binding(disk, archive, name, writer),
        super::read_snapshot(archive, name)
    );
    let id = binding?;
    let mut indexed = index
        .ok()
        .flatten()
        .filter(|(owner, _)| *owner == id)
        .map(|(_, history)| history);
    let tip = if let Some(anchor) = indexed.as_ref().and_then(History::last)
        && anchor.receipt.revision >= minimum
    {
        anchor.clone()
    } else {
        let tip = archive
            .confirmed_snapshot_tip()
            .await?
            .context("archive has no confirmed read snapshot")?;
        // A slightly older index can save a cold reader thousands of group
        // fetches. Match its exact anchor before walking the canonical suffix.
        if let Some(anchor) = indexed.as_ref().and_then(History::last) {
            let usable = !tip.is_checkpoint()
                && anchor.receipt.revision <= tip.receipt.revision
                && if anchor.receipt.revision == tip.receipt.revision {
                    anchor == &tip
                } else {
                    archive
                        .record(anchor.receipt.revision)
                        .await
                        .ok()
                        .flatten()
                        .as_ref()
                        == Some(anchor)
                };
            if !usable {
                indexed = None;
            }
        }
        tip
    };
    if bind_replica {
        bind_read_disk(disk, name, id).await?;
    }
    Ok((id, tip, indexed))
}

#[cfg(test)]
mod tests;
