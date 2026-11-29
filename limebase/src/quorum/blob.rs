//! Immutable chunk keys let the final Raft entry publish a small manifest.
//! Each staging marker permits exactly one manifest to claim its physical chunk.
use super::{Condition, Meta, Outcome};
use anyhow::{Context, Result, ensure};
use redb::{ReadableTable, Table};

pub(crate) const PART_BYTES: usize = 4 * 1024 * 1024;
pub(super) const STAGING_WINDOW: u64 = 65536;
pub(crate) const MAX_PARTS: usize = 16384;

type Objects<'txn> = Table<'txn, &'static str, (u64, &'static [u8])>;

fn stage_key(index: u64) -> String {
    format!("!stage/{index:020}")
}
fn part_key(index: u64) -> String {
    format!("!part/{index:020}")
}

// Manifest layout: Raft publication index, logical size, then immutable part
// indexes in read order. Fixed-width entries support O(1) range reads.
struct Manifest<'a> {
    version: u64,
    size: u64,
    indexes: &'a [u8],
}
impl<'a> Manifest<'a> {
    fn parse(value: &'a [u8]) -> Result<Self> {
        ensure!(value.len() >= 24, "invalid quorum blob header");
        let version = u64::from_be_bytes(value[..8].try_into()?);
        let size = u64::from_be_bytes(value[8..16].try_into()?);
        let n = size.div_ceil(PART_BYTES as u64);
        ensure!(
            version > 0 && n > 0 && n <= MAX_PARTS as u64 && value.len() == 16 + 8 * n as usize,
            "invalid quorum blob manifest"
        );
        Ok(Self {
            version,
            size,
            indexes: &value[16..],
        })
    }
    fn part(&self, position: u64) -> Option<u64> {
        let index = usize::try_from(position).ok()?.checked_mul(8)?;
        self.indexes
            .get(index..index.checked_add(8)?)?
            .try_into()
            .ok()
            .map(u64::from_be_bytes)
    }
}

pub(super) fn metadata(key: &str, version: u64, value: &[u8]) -> Result<Meta> {
    let (version, size) = if version == 0 {
        let m = Manifest::parse(value)?;
        (m.version, m.size)
    } else {
        (version, value.len() as u64)
    };
    Ok(Meta {
        key: key.to_owned(),
        version,
        size,
    })
}

pub(super) fn stage(objects: &mut Objects<'_>, index: u64, bytes: &[u8]) -> Result<Outcome> {
    ensure!(
        !bytes.is_empty() && bytes.len() <= PART_BYTES,
        "invalid blob part"
    );
    objects.insert(part_key(index).as_str(), (index, bytes))?;
    objects.insert(
        stage_key(index).as_str(),
        (index, (bytes.len() as u64).to_be_bytes().as_slice()),
    )?;
    Ok(Outcome::Stored(index))
}

pub(super) fn prune(objects: &mut Objects<'_>, index: u64) -> Result<()> {
    if index <= STAGING_WINDOW {
        return Ok(());
    }
    // Each entry can create at most one staging marker. Reclaim one expired
    // part per mutation so an idle period cannot cause a large catch-up sweep.
    let expired = objects
        .range("!stage/"..=stage_key(index - STAGING_WINDOW).as_str())?
        .next()
        .transpose()?
        .map(|(_, v)| v.value().0);
    if let Some(expired) = expired {
        objects.remove(stage_key(expired).as_str())?;
        objects.remove(part_key(expired).as_str())?;
    }
    Ok(())
}

pub(super) fn allows(condition: &Condition, version: Option<u64>) -> bool {
    match condition {
        Condition::Any => true,
        Condition::Absent | Condition::AbsentWithLease(_) => version.is_none(),
        Condition::Version(expected) => version == Some(*expected),
    }
}

pub(super) struct Previous {
    pub version: u64,
    parts: Vec<u64>,
}
pub(super) fn previous(objects: &Objects<'_>, key: &str) -> Result<Option<Previous>> {
    let Some(old) = objects.get(key)? else {
        return Ok(None);
    };
    let (stamp, value) = old.value();
    let previous = if stamp == 0 {
        let manifest = Manifest::parse(value)?;
        let parts = manifest
            .indexes
            .chunks_exact(8)
            .map(|v| Ok(u64::from_be_bytes(v.try_into()?)))
            .collect::<Result<Vec<_>>>()?;
        Previous {
            version: manifest.version,
            parts,
        }
    } else {
        Previous {
            version: stamp,
            parts: Vec::new(),
        }
    };
    Ok(Some(previous))
}

pub(super) fn retire(objects: &mut Objects<'_>, previous: Option<Previous>) -> Result<()> {
    if let Some(old) = previous {
        for index in old.parts {
            objects.remove(part_key(index).as_str())?;
        }
    }
    Ok(())
}

pub(super) fn assemble(
    objects: &mut Objects<'_>,
    index: u64,
    key: &str,
    condition: &Condition,
    parts: &[u64],
) -> Result<Outcome> {
    ensure!(
        !parts.is_empty() && parts.len() <= MAX_PARTS && parts.windows(2).all(|p| p[0] < p[1]),
        "invalid staged parts"
    );
    // Physical reclamation is incremental. An expired marker is no longer
    // claimable even when another abandoned part was pruned by this entry.
    if index.saturating_sub(parts[0]) >= STAGING_WINDOW {
        return Ok(Outcome::Missing);
    }
    let mut size = 0;
    // Validate all markers before consuming any. An expired, previously
    // claimed, or short interior part leaves every other staging marker intact.
    for (n, part) in parts.iter().enumerate() {
        let Some(marker) = objects.get(stage_key(*part).as_str())? else {
            return Ok(Outcome::Missing);
        };
        let (stamp, encoded) = marker.value();
        let len = u64::from_be_bytes(encoded.try_into()?);
        ensure!(
            stamp == *part && len > 0 && len <= PART_BYTES as u64,
            "invalid chunk staging metadata"
        );
        if n + 1 < parts.len() && len != PART_BYTES as u64 {
            return Ok(Outcome::Missing);
        }
        size += len;
    }

    let previous = previous(objects, key)?;
    let accepted = allows(condition, previous.as_ref().map(|p| p.version));
    for part in parts {
        objects.remove(stage_key(*part).as_str())?;
        if !accepted {
            objects.remove(part_key(*part).as_str())?;
        }
    }
    if !accepted {
        return Ok(Outcome::Precondition);
    }
    let mut manifest = Vec::with_capacity(16 + parts.len() * 8);
    manifest.extend_from_slice(&index.to_be_bytes());
    manifest.extend_from_slice(&size.to_be_bytes());
    for part in parts {
        manifest.extend_from_slice(&part.to_be_bytes());
    }
    retire(objects, previous)?;
    objects.insert(key, (0, manifest.as_slice()))?;
    Ok(Outcome::Stored(index))
}

pub(super) fn read_part<T: ReadableTable<&'static str, (u64, &'static [u8])>>(
    objects: &T,
    key: &str,
    version: u64,
    part: u64,
) -> Result<Outcome> {
    let Some(current) = objects.get(key)? else {
        return Ok(Outcome::Missing);
    };
    let (stamp, value) = current.value();
    if stamp != 0 {
        return Ok(Outcome::Precondition);
    }
    let manifest = Manifest::parse(value)?;
    if manifest.version != version {
        return Ok(Outcome::Precondition);
    }
    let Some(index) = manifest.part(part) else {
        return Ok(Outcome::Precondition);
    };
    let chunk = objects
        .get(part_key(index).as_str())?
        .context("missing committed blob part")?;
    let (stamp, bytes) = chunk.value();
    ensure!(
        stamp == index
            && bytes.len() as u64
                == (manifest.size - part * PART_BYTES as u64).min(PART_BYTES as u64),
        "invalid committed chunk"
    );
    Ok(Outcome::Part(bytes.to_vec()))
}
