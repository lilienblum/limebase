//! A signed routing hint for an operator-selected primary. Reading it never
//! grants write authority. Planned transfers also distribute it over peers.
use super::*;
use crate::archive_reader::{archive_path, signature};
use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt, stream};

// Reserve a range of handoff generations for each fenced recovery. A partitioned
// primary can transfer offline without knowing about the next recovery epoch.
pub const PRIMARY_LOCATION: &str = "x-limebase-primary-location";
const EPOCH: u64 = 1 << 32;
const LIMIT: usize = 4096;

pub(super) fn recovery_epoch(generation: u64) -> u64 {
    generation / EPOCH
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(super) struct Location {
    pub archive: Uuid,
    pub generation: u64,
    pub primary: Url,
    pub disk: Uuid,
}

impl From<&WriterGrant> for Location {
    fn from(g: &WriterGrant) -> Self {
        Self {
            archive: g.archive_id,
            generation: g.generation,
            primary: g.target.clone(),
            disk: g.target_id,
        }
    }
}

pub(super) fn next_handoff(current: u64) -> Result<u64> {
    let next = current
        .checked_add(1)
        .context("handoff generation exhausted")?;
    ensure!(
        next / EPOCH == current / EPOCH,
        "handoff generations exhausted within recovery epoch"
    );
    Ok(next)
}

impl Location {
    fn encode(&self, db: &Database, name: Option<&str>) -> Result<Bytes> {
        let body = serde_json::to_vec(&(name, self))?;
        let mut bytes = signature(db, b"primary-location", &body).to_vec();
        bytes.extend(body);
        ensure!(bytes.len() <= LIMIT, "primary location too large");
        Ok(bytes.into())
    }
    fn decode(db: &Database, name: Option<&str>, bytes: &[u8]) -> Result<Self> {
        ensure!(bytes.len() <= LIMIT, "oversized primary location");
        let (tag, body) = bytes
            .split_at_checked(32)
            .context("invalid primary location")?;
        ensure!(
            signature(db, b"primary-location", body).as_ref() == tag,
            "invalid primary location signature"
        );
        let (scope, route): (Option<String>, Self) = serde_json::from_slice(body)?;
        let mut url = route.primary.clone();
        transport::normalize(&mut url)?;
        ensure!(
            scope.as_deref() == name
                && route.generation > 0
                && url == route.primary
                && !route.disk.is_nil()
                && route.archive.get_version_num() == 8,
            "invalid primary location identity"
        );
        Ok(route)
    }
}

fn directory(db: &Database) -> object_store::path::Path {
    archive_path(db).child("primary-locations")
}

// Transfers are rare. A numbered immutable record works on the same stores as
// the journal. A delayed announcement cannot overwrite a later recovery.
pub(super) async fn read(
    db: &Database,
    name: Option<&str>,
    after: u64,
) -> Result<Option<Location>> {
    let prefix = directory(db);
    let last = crate::archive_reader::largest_after(db, &prefix, after).await?;
    if last == after {
        return Ok(None);
    }
    Ok(Some(read_location(db, name, last).await?))
}

async fn read_location(db: &Database, name: Option<&str>, generation: u64) -> Result<Location> {
    let object = db
        .store
        .get(&directory(db).child(format!("{generation:020}")))
        .await?;
    ensure!(
        object.meta.size <= LIMIT as u64,
        "oversized primary location"
    );
    let route = Location::decode(db, name, &object.bytes().await?)?;
    ensure!(route.generation == generation, "misplaced primary location");
    Ok(route)
}

// A blank replica may have bootstrapped from an intermediate primary. Prove
// that address belonged to this archive without using an old record as a route.
pub(super) async fn was_selected(
    db: &Database,
    name: Option<&str>,
    archive: Uuid,
    address: &str,
) -> Result<bool> {
    let prefix = directory(db);
    let candidates = db.store.list(Some(&prefix)).map_ok(|object| async move {
        let generation: u64 = object
            .location
            .filename()
            .context("missing primary generation")?
            .parse()?;
        ensure!(
            object.location == directory(db).child(format!("{generation:020}")),
            "misplaced primary location"
        );
        read_location(db, name, generation).await
    });
    let mut candidates = candidates
        .map_err(anyhow::Error::from)
        .try_buffer_unordered(4);
    while let Some(location) = candidates.try_next().await? {
        if location.archive == archive && location.primary.as_str() == address {
            return Ok(true);
        }
    }
    Ok(false)
}

async fn put(db: &Database, name: Option<&str>, next: &Location) -> Result<()> {
    let path = directory(db).child(format!("{:020}", next.generation));
    archive::immutable(db, &path, next.encode(db, name)?).await
}

pub(super) struct RecoverySelection {
    generation: u64,
}

impl RecoverySelection {
    pub(super) async fn start(
        db: &Database,
        name: Option<&DatabaseName>,
        id: Uuid,
    ) -> Result<Self> {
        let old = read(db, name.map(DatabaseName::as_str), 0).await?;
        ensure!(
            old.as_ref().is_none_or(|r| r.archive == id),
            "primary locator belongs to a different archive"
        );
        let epoch = old.as_ref().map_or(0, |r| r.generation / EPOCH);
        let generation = (epoch + 1)
            .checked_mul(EPOCH)
            .context("primary recovery epochs exhausted")?;
        Ok(Self { generation })
    }
    pub(super) async fn select(
        self,
        staging: &Path,
        db: &Database,
        name: Option<&DatabaseName>,
        id: Uuid,
        url: Url,
    ) -> Result<()> {
        let route = authority::prepare_replacement(staging, db, name, id, url, self.generation)?;
        put(db, name.map(DatabaseName::as_str), &route).await
    }
}

impl Shared {
    pub(super) async fn announce_primary(&self) {
        let Some(location) = self.authority.location() else {
            return;
        };
        // Fenced recovery publishes its selection before installing the disk.
        if location.generation.is_multiple_of(EPOCH) {
            return;
        }
        let name = self.name.as_ref().map(DatabaseName::as_str);
        let mut delay = TICK;
        loop {
            match put(&self.archive, name, &location).await {
                Ok(()) => return,
                Err(e) => self.local.warn(
                    module_path!(),
                    format_args!("Publishing primary location: {e:#}"),
                ),
            }
            tokio::time::sleep(delay).await;
            delay = (delay * 2).min(Duration::from_secs(30));
        }
    }

    pub(super) fn check_primary_stream(
        &self,
        url: &Url,
        archive_id: Uuid,
        redirect: bool,
        header: Option<&reqwest::header::HeaderValue>,
    ) -> Result<u64> {
        let Some(value) = header else {
            ensure!(
                !redirect && self.authority.location().is_none(),
                "primary omitted its selected disk identity"
            );
            return Ok(0);
        };
        ensure!(value.len() <= LIMIT * 2, "oversized primary header");
        let name = self.name.as_ref().map(DatabaseName::as_str);
        let location = Location::decode(&self.local, name, &hex::decode(value.as_bytes())?)?;
        if redirect {
            ensure!(
                self.database_url(&self.writer_url()) == *url,
                "redirect came from a former primary"
            );
            ensure!(
                self.learn_location(&location, archive_id)?,
                "redirect does not advance the primary generation"
            );
            return Ok(location.generation);
        }
        ensure!(
            self.database_url(&location.primary) == *url,
            "stream is not from the selected URL"
        );
        self.learn_location(&location, archive_id)?;
        ensure!(
            self.authority.location().as_ref() == Some(&location),
            "stream is from a previous primary"
        );
        Ok(location.generation)
    }

    fn learn_location(&self, location: &Location, id: Uuid) -> Result<bool> {
        ensure!(
            location.archive == id,
            "primary location belongs to another archive"
        );
        self.check_handoff_peer(&location.primary)?;
        if self.authority.learn(location)? {
            self.role_changed.send_replace(());
            return Ok(true);
        }
        Ok(false)
    }

    pub(super) async fn discover_primary(&self) -> Result<()> {
        let name = self.name.as_ref().map(DatabaseName::as_str);
        let local = archive::fixed_archive_id(&self.local, name).await?;
        let bucket = async {
            let Some(route) = read(&self.archive, name, self.authority.generation()).await? else {
                return Ok(false);
            };
            if route.generation <= self.authority.generation() {
                return Ok(false);
            }
            // An unbound disk must verify the live owner, database identity and
            // configured bootstrap address before trusting a relocation.
            let id = match local {
                Some(id) => id,
                None => {
                    archive::read_binding(
                        &self.local,
                        &self.archive,
                        name,
                        self.writer_url().as_str(),
                    )
                    .await?
                }
            };
            self.check_handoff_peer(&route.primary)?;
            ensure!(id == route.archive, "archive primary location mismatch");
            if local.is_none() {
                archive::bind_read_disk(&self.local, name, id).await?;
            }
            self.learn_location(&route, id)
        };
        let peers = async {
            let Some(id) = local else { return false };
            let peers = self.control.peers.read().unwrap().clone();
            let mut replies = stream::iter(peers)
                .map(|peer| async move {
                    let url = self
                        .database_url(&peer)
                        .join("cluster/v1/primary-location")?;
                    let mut reply = self
                        .control
                        .client
                        .get(url)
                        .bearer_auth(self.control.token())
                        .timeout(TICK)
                        .send()
                        .await?
                        .error_for_status()?;
                    let bytes = read_control_body(&mut reply).await?;
                    Location::decode(&self.local, name, &bytes)
                })
                .buffer_unordered(4);
            while let Some(reply) = replies.next().await {
                let Ok(route) = reply else { continue };
                if route.generation > self.authority.generation() {
                    match self.learn_location(&route, id) {
                        Ok(true) => return true,
                        Ok(false) => (),
                        Err(err) => self.local.warn(
                            module_path!(),
                            format_args!("Ignoring peer primary location: {err:#}"),
                        ),
                    }
                }
            }
            false
        };
        tokio::pin!(bucket, peers);
        tokio::select! {
            found = &mut peers => if !found { bucket.await?; },
            result = &mut bucket => if !matches!(result, Ok(true)) && !peers.await { result?; },
        }
        Ok(())
    }
}

impl Cluster {
    /// The selected primary and archive proof to return to an authenticated subscriber.
    pub async fn stream_redirect(&self) -> Result<Option<(Bytes, String)>> {
        let s = &self.0.state;
        let Some(route) = s
            .authority
            .location()
            .filter(|l| l.disk != s.authority.disk_id())
        else {
            return Ok(None);
        };
        let name = s.name.as_ref().map(DatabaseName::as_str);
        Ok(Some((
            route.encode(&s.local, name)?,
            archive::writer_proof(&s.local, name).await?,
        )))
    }

    #[cfg(feature = "http")]
    pub(crate) fn primary_disk_at(&self, peer: &Url) -> Result<Option<Uuid>> {
        let s = &self.0.state;
        let Some(route) = s.authority.location() else {
            return Ok(None);
        };
        ensure!(
            s.database_url(&route.primary) == *peer,
            "primary changed during forwarding"
        );
        Ok(Some(route.disk))
    }

    #[cfg(feature = "http")]
    pub(crate) fn disk_id(&self) -> Uuid {
        self.0.state.authority.disk_id()
    }

    /// Signed selection for peer discovery and the primary stream response header.
    pub fn primary_location(&self) -> Result<Option<Bytes>> {
        let s = &self.0.state;
        s.authority
            .location()
            .map(|r| r.encode(&s.local, s.name.as_ref().map(DatabaseName::as_str)))
            .transpose()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::{ObjectStore, memory::InMemory};

    #[tokio::test]
    async fn signed_selections_are_scoped_monotonic_and_create_only() -> Result<()> {
        let store = Arc::new(InMemory::new());
        let db = Database::new(store.clone(), "shop".into(), [3; 32]);
        let id = uuid::Builder::from_custom_bytes(*Uuid::new_v4().as_bytes()).into_uuid();
        let name = Some("orders");
        let route = Location {
            primary: Url::parse("http://first/")?,
            archive: id,
            disk: Uuid::new_v4(),
            generation: 1,
        };
        put(&db, name, &route).await?;
        let recovery = RecoverySelection::start(&db, Some(&"orders".parse()?), id).await?;
        assert_eq!(recovery.generation, EPOCH);
        let next = Location {
            primary: Url::parse("http://next/")?,
            generation: recovery.generation,
            ..route.clone()
        };
        let rival = Location {
            disk: Uuid::new_v4(),
            ..next.clone()
        };
        let (a, b) = tokio::join!(put(&db, name, &next), put(&db, name, &rival));
        assert_ne!(a.is_ok(), b.is_ok());
        let winner = if a.is_ok() { &next } else { &rival };
        put(&db, name, winner).await?;
        put(&db, name, &route).await?;
        assert_eq!(read(&db, name, 0).await?.as_ref(), Some(winner));
        assert!(was_selected(&db, name, id, route.primary.as_str()).await?);
        assert!(!was_selected(&db, name, id, "http://unrelated/").await?);
        assert!(read(&db, name, EPOCH).await?.is_none());
        assert_eq!(next_handoff(EPOCH)?, EPOCH + 1);
        assert!(next_handoff(EPOCH - 1).is_err());
        assert!(read(&db, Some("unrelated"), 0).await.is_err());
        assert!(
            Location::decode(
                &Database::new(store.clone(), "other".into(), [3; 32]),
                name,
                &winner.encode(&db, name)?
            )
            .is_err()
        );
        let next_key = directory(&db).child(format!("{:020}", EPOCH + 1));
        store
            .put(&next_key, winner.encode(&db, name)?.into())
            .await?;
        assert!(read(&db, name, EPOCH).await.is_err());
        Ok(())
    }
}
