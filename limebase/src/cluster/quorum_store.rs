//! Expose the committed Raft state through the same conditional object operations
//! used for writer fencing, immutable database publications and snapshot reads.
use std::{fmt, time::UNIX_EPOCH};

use anyhow::{Context, Result as AnyResult, ensure};
use async_trait::async_trait;
use bytes::Bytes;
use futures_util::{
    StreamExt, TryStreamExt,
    stream::{self, BoxStream},
};
use object_store::{
    Error, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
    path::Path,
};
use sha2::{Digest, Sha256};
use tokio::sync::OnceCell;
use uuid::Uuid;

mod enrollment;
pub(crate) use enrollment::Deployment;

use crate::{
    Database,
    quorum::{Command, Condition, MAX_PARTS, Outcome, PART_BYTES, Quorum},
};

#[derive(Debug, thiserror::Error)]
#[error("SQL writer no longer owns the quorum lease")]
pub(crate) struct LeaseChanged(pub Option<crate::Receipt>);

pub(crate) struct QuorumStore {
    raft: OnceCell<(Quorum, Uuid)>,
    root: std::path::PathBuf,
    local: String,
    pub(super) voters: Vec<String>,
    replace_voter: Option<u64>,
    campaign_delay_ticks: usize,
    configuration: String,
    token: String,
    client: reqwest::Client,
    registry: Database,
    registration: Path,
    disk_id: uuid::Uuid,
}

impl QuorumStore {
    pub(super) fn new(
        config: &super::ClusterConfig,
        authority: &Database,
        client: reqwest::Client,
    ) -> AnyResult<Self> {
        let mut voters = config.voters.clone();
        for url in &mut voters {
            super::discovery::normalize(url)?;
        }
        let mut voters: Vec<_> = voters.into_iter().map(String::from).collect();
        voters.sort();
        ensure!(
            voters.len() >= 3 && voters.len() % 2 == 1 && voters.windows(2).all(|p| p[0] != p[1]),
            "Limebase voter groups require an odd number of at least three distinct voter URLs. For one or two servers with shared bucket storage, omit all voter URLs to confirm writes in the bucket"
        );
        let mut local = config.node_url.clone();
        super::discovery::normalize(&mut local)?;
        ensure!(
            voters.iter().any(|u| u == local.as_str()),
            "this node must be in the voter set"
        );
        ensure!(
            config
                .preferred_leaders
                .iter()
                .all(|url| voters.iter().any(|voter| voter == url.as_str())),
            "each preferred leader must be a configured voter"
        );
        let ranked = config.preferred_leaders.len();
        let rank = config
            .preferred_leaders
            .iter()
            .position(|voter| voter == &local)
            .unwrap_or(ranked);
        let campaign_delay_ticks = crate::quorum::campaign_delay_ticks(rank, ranked);
        let roster = serde_json::to_vec(&(&voters, authority.storage_prefix().as_ref()))?;
        let mut hash = Sha256::new();
        hash.update(b"limebase/openraft-deployment\0");
        hash.update(authority.key);
        hash.update(roster);
        let configuration = hex::encode(hash.finalize());
        Ok(Self {
            raft: OnceCell::new(),
            root: config.replica_directory.join("quorum"),
            disk_id: super::discovery::node_id(&config.replica_directory)?,
            registration: authority.storage_prefix().child("quorum-members"),
            registry: authority.clone(),
            local: local.into(),
            voters,
            campaign_delay_ticks,
            configuration,
            replace_voter: config.replace_voter,
            token: config.replication_token.clone(),
            client,
        })
    }

    pub(crate) fn active(&self) -> Option<&Quorum> {
        self.raft.get().map(|(node, _)| node)
    }

    pub(super) async fn node(&self) -> AnyResult<&Quorum> {
        self.raft
            .get_or_try_init(|| self.enroll())
            .await
            .map(|(node, _)| node)
    }

    /// Check the configured backup destination before restoring from it or
    /// archiving to it. The Raft group itself needs only its retained disks.
    pub(super) async fn archive_id(&self) -> AnyResult<Uuid> {
        let (_, id) = self.raft.get_or_try_init(|| self.enroll()).await?;
        self.registry.verify_archive_storage(*id).await?;
        self.verify_registration("configuration", &self.configuration_record(*id)?)
            .await?;
        Ok(*id)
    }

    fn list_pages(
        &self,
        prefix: Option<&Path>,
        offset: Option<&Path>,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        let mut prefix = prefix.map(ToString::to_string).unwrap_or_default();
        if !prefix.is_empty() {
            prefix.push('/');
        }
        let Some(raft) = self.active().cloned() else {
            return stream::once(async { Err(error(anyhow::anyhow!("quorum is starting"))) })
                .boxed();
        };
        // Every poll after a page is consumed starts a new linearizable read.
        // The last key is exclusive, including when that key was since deleted.
        stream::try_unfold(
            Some((raft, prefix, offset.map(ToString::to_string))),
            |page| async move {
                let Some((raft, prefix, after)) = page else {
                    return Ok(None);
                };
                let outcome = raft
                    .execute(Command::List {
                        prefix: prefix.clone(),
                        after,
                    })
                    .await
                    .map_err(error)?;
                let Outcome::Objects { entries, more } = outcome else {
                    return Err(error(anyhow::anyhow!("unexpected list response")));
                };
                let next = if more {
                    let last = entries
                        .last()
                        .ok_or_else(|| error(anyhow::anyhow!("empty quorum continuation page")))?;
                    Some((raft, prefix, Some(last.key.clone())))
                } else {
                    None
                };
                let rows = stream::iter(
                    entries
                        .into_iter()
                        .map(|obj| Ok(meta(Path::parse(obj.key)?, obj.version, obj.size))),
                );
                Ok(Some((rows, next)))
            },
        )
        .try_flatten()
        .boxed()
    }

    async fn command(&self, command: Command) -> Result<Outcome> {
        self.node()
            .await
            .map_err(error)?
            .execute(command)
            .await
            .map_err(error)
    }
}

fn error(e: anyhow::Error) -> Error {
    Error::Generic {
        store: "quorum",
        source: e.into(),
    }
}
fn unsupported(message: &'static str) -> Error {
    Error::NotSupported {
        source: message.into(),
    }
}
fn missing(path: &Path) -> Error {
    Error::NotFound {
        path: path.to_string(),
        source: "object does not exist".into(),
    }
}
fn meta(location: Path, version: u64, size: u64) -> ObjectMeta {
    ObjectMeta {
        location,
        size,
        last_modified: UNIX_EPOCH.into(),
        e_tag: Some(version.to_string()),
        version: None,
    }
}

impl fmt::Display for QuorumStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "QuorumStore({})", self.local)
    }
}
impl fmt::Debug for QuorumStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

#[async_trait]
impl ObjectStore for QuorumStore {
    async fn put_opts(
        &self,
        path: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        let condition = match &opts.mode {
            PutMode::Overwrite => Condition::Any,
            PutMode::Create => opts
                .extensions
                .get::<crate::quorum::LeaseGuard>()
                .cloned()
                .map_or(Condition::Absent, Condition::AbsentWithLease),
            PutMode::Update(v) => {
                Condition::Version(v.e_tag.as_deref().and_then(|s| s.parse().ok()).ok_or_else(
                    || Error::Precondition {
                        path: path.to_string(),
                        source: "invalid object version".into(),
                    },
                )?)
            }
        };
        let part_count = payload.content_length().div_ceil(PART_BYTES);
        if part_count > MAX_PARTS {
            return Err(unsupported("object exceeds the quorum manifest size limit"));
        }
        let bytes = Bytes::from(payload);
        let key = path.to_string();
        let command = if bytes.len() <= PART_BYTES {
            Command::Put {
                key,
                value: bytes.to_vec(),
                condition,
            }
        } else {
            let mut parts = Vec::with_capacity(part_count);
            for part in bytes.chunks(PART_BYTES) {
                match self
                    .command(Command::Stage {
                        value: part.to_vec(),
                    })
                    .await?
                {
                    Outcome::Stored(index) => parts.push(index),
                    _ => return Err(error(anyhow::anyhow!("failed to stage quorum blob part"))),
                }
            }
            Command::Assemble {
                key,
                condition,
                parts,
            }
        };
        let out = self.command(command).await?;
        match out {
            Outcome::Stored(version) => Ok(PutResult {
                e_tag: Some(version.to_string()),
                version: None,
            }),
            Outcome::LeaseChanged(current) => Err(Error::Precondition {
                path: path.to_string(),
                source: Box::new(LeaseChanged(current)),
            }),
            Outcome::Precondition if opts.mode == PutMode::Create => Err(Error::AlreadyExists {
                path: path.to_string(),
                source: "object exists".into(),
            }),
            Outcome::Precondition | Outcome::Missing => Err(Error::Precondition {
                path: path.to_string(),
                source: "object changed".into(),
            }),
            _ => Err(error(anyhow::anyhow!("unexpected put response"))),
        }
    }

    async fn get_opts(&self, path: &Path, opts: GetOptions) -> Result<GetResult> {
        let (meta, inline) = match self
            .command(Command::Get {
                key: path.to_string(),
            })
            .await?
        {
            Outcome::Object(obj) => (
                meta(path.clone(), obj.version, obj.value.len() as u64),
                Some(Bytes::from(obj.value)),
            ),
            Outcome::Large(obj) => (meta(path.clone(), obj.version, obj.size), None),
            Outcome::Missing => return Err(missing(path)),
            _ => return Err(error(anyhow::anyhow!("unexpected get response"))),
        };
        opts.check_preconditions(&meta)?;
        let range = opts
            .range
            .map(|r| r.as_range(meta.size))
            .transpose()
            .map_err(|e| error(e.into()))?
            .unwrap_or(0..meta.size);
        let payload = if opts.head || range.is_empty() {
            stream::empty().boxed()
        } else if let Some(bytes) = inline {
            let bytes = bytes.slice(range.start as usize..range.end as usize);
            stream::once(async move { Ok(bytes) }).boxed()
        } else {
            let raft = self.node().await.map_err(error)?.clone();
            let key = path.to_string();
            let version = meta
                .e_tag
                .as_deref()
                .unwrap()
                .parse()
                .expect("Raft object version");
            let start = range.start;
            let end = range.end;
            let part_bytes = PART_BYTES as u64;
            stream::iter(start / part_bytes..end.div_ceil(part_bytes))
                .then(move |part| {
                    let raft = raft.clone();
                    let key = key.clone();
                    async move {
                        match raft
                            .execute(Command::ReadPart {
                                key: key.clone(),
                                version,
                                part,
                            })
                            .await
                            .map_err(error)?
                        {
                            Outcome::Part(bytes) => {
                                let lo = start.saturating_sub(part * part_bytes) as usize;
                                let hi = (end - part * part_bytes).min(bytes.len() as u64) as usize;
                                Ok(Bytes::from(bytes).slice(lo..hi))
                            }
                            _ => Err(Error::Precondition {
                                path: key,
                                source: "object changed while reading".into(),
                            }),
                        }
                    }
                })
                .boxed()
        };
        Ok(GetResult {
            meta,
            range,
            payload: GetResultPayload::Stream(payload),
            attributes: Default::default(),
        })
    }

    async fn delete(&self, path: &Path) -> Result<()> {
        match self
            .command(Command::Delete {
                key: path.to_string(),
                condition: Condition::Any,
            })
            .await?
        {
            Outcome::Deleted | Outcome::Missing => Ok(()),
            _ => Err(error(anyhow::anyhow!("unexpected delete response"))),
        }
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.list_pages(prefix, None)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        self.list_pages(prefix, Some(offset))
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        let prefix = prefix.cloned().unwrap_or_default();
        let mut entries = self.list(Some(&prefix));
        let mut objects = Vec::new();
        let mut common = std::collections::BTreeSet::new();
        while let Some(obj) = entries.try_next().await? {
            let mut parts = obj
                .location
                .prefix_match(&prefix)
                .expect("listed path has prefix");
            if let (Some(first), Some(_)) = (parts.next(), parts.next()) {
                common.insert(prefix.child(first));
            } else {
                drop(parts);
                objects.push(obj);
            }
        }
        Ok(ListResult {
            objects,
            common_prefixes: common.into_iter().collect(),
        })
    }

    async fn put_multipart_opts(
        &self,
        _: &Path,
        _: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        Err(unsupported(
            "multipart writes to the replicated object store",
        ))
    }
    async fn copy(&self, from: &Path, to: &Path) -> Result<()> {
        let content = self.get(from).await?.bytes().await?;
        self.put(to, content.into()).await?;
        Ok(())
    }
    async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> Result<()> {
        let content = self.get(from).await?.bytes().await?;
        self.put_opts(to, content.into(), PutMode::Create.into())
            .await?;
        Ok(())
    }
}
