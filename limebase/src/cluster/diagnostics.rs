//! Observations collected by one member for an operator. No discovery or role changes.
use super::*;
use futures_util::{StreamExt, stream};

/// The local authority identifies the writer even when that writer is unreachable.
/// Members report at slightly different times, so revisions are samples.
#[derive(Debug, Serialize, Deserialize)]
pub struct ClusterDiagnostics {
    /// Advertised database URL, or "local" on a standalone server without one.
    pub node: String,
    pub writer: String,
    pub writer_generation: u64,
    pub members: Vec<MemberDiagnostics>,
    pub archive: ArchiveCheckpoint,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct MemberDiagnostics {
    pub node: String,
    /// Absent when the node was unreachable or disagreed on identity or authority.
    pub status: Option<PeerStatus>,
    pub error: Option<String>,
}

/// Zero is an observed empty archive. A writer confirmation can predate the request.
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "source", rename_all = "snake_case")]
pub enum ArchiveCheckpoint {
    Writer { revision: u64 },
    Archive { revision: u64 },
    Unknown { reason: String },
}

impl MemberDiagnostics {
    fn new(node: &Url, result: Result<PeerStatus>) -> Self {
        let (status, error) = match result {
            Ok(status) => (Some(status), None),
            Err(error) => (None, Some(error.to_string())),
        };
        Self {
            node: node.to_string(),
            status,
            error,
        }
    }
}

impl Cluster {
    /// Sample this database's local node, its writer, and its explicitly configured peers.
    /// A missing writer checkpoint triggers a bounded read of the configured archive.
    pub async fn diagnostics(&self) -> ClusterDiagnostics {
        let state = &self.0.state;
        let first_writer = state.database_url(&state.writer_url());
        let mut targets = self.peers();
        if first_writer != state.node {
            targets.retain(|node| node != &first_writer);
            targets.insert(0, first_writer);
        }
        let deadline = Instant::now() + Duration::from_secs(4);
        let mut observations = stream::iter(targets)
            .map(|node| async move {
                let result = probe(state, &node, deadline).await;
                (node, result)
            })
            .buffer_unordered(8)
            .collect::<Vec<_>>()
            .await;

        // A handoff may finish while we await the probes. Compare every observation
        // with the latest local generation. Never follow a peer-supplied writer URL.
        let owner = state.authority.current();
        let writer = state.database_url(&owner.writer);
        let mut local = self.status();
        let name = state.name.as_ref().map(DatabaseName::as_str);
        // A quarantined or freshly restarted replica may never open its SQL replica
        // session. Its authenticated on-disk binding still identifies its history.
        let local_archive = match local
            .archive_id
            .or_else(|| owner.grant.as_ref().map(|g| g.archive_id))
        {
            Some(id) => Some(id),
            None => tokio::time::timeout(TICK, archive::fixed_archive_id(&state.local, name))
                .await
                .ok()
                .and_then(Result::ok)
                .flatten(),
        };
        local.archive_id = local_archive;
        observations.push((
            state.node.clone(),
            state.authority.check_health().map(|()| local),
        ));
        if !observations.iter().any(|(node, _)| node == &writer) {
            observations.push((
                writer.clone(),
                Err(anyhow::anyhow!(
                    "writer changed during status collection; retry"
                )),
            ));
        }
        let mut members = observations
            .into_iter()
            .map(|(node, result)| {
                let result = result.and_then(|status| {
                    validate(&status, &node, &writer, &owner, local_archive)?;
                    Ok(status)
                });
                MemberDiagnostics::new(&node, result)
            })
            .collect::<Vec<_>>();
        members.sort_unstable_by(|a, b| a.node.cmp(&b.node));
        let writer_checkpoint = members
            .iter()
            .find(|member| member.node == writer.as_str())
            .and_then(|member| member.status.as_ref())
            .filter(|status| status.write_ready)
            .and_then(|status| status.archived_revision);
        let archive = match writer_checkpoint {
            Some(revision) => ArchiveCheckpoint::Writer { revision },
            None => {
                let identity = if state.control.single_node {
                    "standalone"
                } else {
                    owner.writer.as_str()
                };
                let read =
                    archive::verified_read_tip(&state.local, &state.archive, name, identity, false);
                match tokio::time::timeout(IDLE_INTERVAL, read).await {
                    Ok(Ok((id, tip))) if local_archive.is_none_or(|expected| expected == id) => {
                        ArchiveCheckpoint::Archive {
                            revision: tip.map_or(0, |record| record.receipt.revision),
                        }
                    }
                    Ok(Ok(_)) => ArchiveCheckpoint::Unknown {
                        reason: "configured archive differs from the local archive identity".into(),
                    },
                    Ok(Err(_)) => ArchiveCheckpoint::Unknown {
                        reason: "unable to read or verify the configured archive".into(),
                    },
                    Err(_) => ArchiveCheckpoint::Unknown {
                        reason: "archive verification timed out".into(),
                    },
                }
            }
        };
        let (node, writer) = if state.control.single_node {
            // The private loopback placeholder used for routing is not an advertised URL.
            for member in &mut members {
                member.node = "local".into();
                if let Some(status) = &mut member.status {
                    status.node = "local".into();
                    status.leader = "local".into();
                }
            }
            ("local".into(), "local".into())
        } else {
            (state.node.to_string(), writer.into())
        };
        ClusterDiagnostics {
            node,
            writer,
            writer_generation: owner.generation,
            members,
            archive,
        }
    }
}

fn validate(
    status: &PeerStatus,
    node: &Url,
    writer: &Url,
    owner: &authority::AuthorityState,
    local_archive: Option<Uuid>,
) -> Result<()> {
    ensure!(
        status.node == node.as_str(),
        "peer reported a different node URL"
    );
    ensure!(
        status.leader == writer.as_str() && status.writer_generation == owner.generation,
        "peer reports a different writer or handoff generation"
    );
    ensure!(
        !status.write_ready || node == writer,
        "replica reports that it accepts writes"
    );
    if status.write_ready
        || status.applied_revision.is_some()
        || status.archived_revision.is_some()
        || status.archive_read_revision.is_some()
    {
        ensure!(
            local_archive.is_some(),
            "this node could not verify its archive identity"
        );
        ensure!(
            status.archive_id.is_some(),
            "peer has no verified archive identity"
        );
    }
    if let Some((expected, reported)) = local_archive.zip(status.archive_id) {
        ensure!(expected == reported, "peer is bound to a different archive");
    }
    if node == writer
        && let Some(grant) = &owner.grant
    {
        ensure!(
            status.disk_id == grant.target_id,
            "writer disk differs from the handoff grant"
        );
    }
    Ok(())
}

async fn probe(state: &Shared, node: &Url, deadline: Instant) -> Result<PeerStatus> {
    let remaining = deadline.saturating_duration_since(Instant::now());
    ensure!(!remaining.is_zero(), "peer status deadline exceeded");
    let mut reply = state
        .control
        .client
        .get(node.join("cluster/v1/status")?)
        .bearer_auth(state.control.token())
        .timeout(remaining.min(Duration::from_secs(2)))
        .send()
        .await
        .context("peer did not answer the status request")?;
    ensure!(
        reply.status().is_success(),
        "peer returned HTTP {}",
        reply.status()
    );
    let body = read_control_body(&mut reply)
        .await
        .context("could not read peer status")?;
    let mut status: PeerStatus = serde_json::from_slice(&body).context("invalid peer status")?;
    if status.write_ready {
        let proof = reply
            .headers()
            .get(ARCHIVE_PROOF)
            .context("missing writer archive proof")?
            .to_str()?;
        let (id, _) = archive::verify_stream_proof(
            &state.local,
            state.name.as_ref().map(DatabaseName::as_str),
            proof,
        )
        .context("could not verify writer archive identity")?;
        ensure!(
            status.archive_id.is_none_or(|reported| reported == id),
            "writer's reported archive differs from its signed identity"
        );
        status.archive_id = Some(id);
    }
    Ok(status)
}

#[cfg(all(test, feature = "http"))]
mod tests {
    use super::*;
    use axum::{Router, routing::get};
    use object_store::{ObjectStore, memory::InMemory};

    #[tokio::test]
    async fn offline_writer_reports_only_a_verified_archive_without_claiming_or_binding()
    -> Result<()> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let writer = Url::parse(&format!("http://{}/", listener.local_addr()?))?;
        let offline = Router::new().route(
            "/cluster/v1/status",
            get(|| async { StatusCode::SERVICE_UNAVAILABLE }),
        );
        let server = tokio::spawn(axum::serve(listener, offline).into_future());
        let store = Arc::new(InMemory::new());
        let backup = Database::new(store.clone(), "orders".into(), [24; 32]);
        let dir = tempfile::tempdir()?;
        let replica = Cluster::open_configured(
            backup.clone(),
            ClusterConfig::new(Url::parse("http://replica.test/")?, dir.path(), "token")
                .follow(writer.clone()),
        )?;
        replica.stop_workers().await;
        let report = replica.diagnostics().await;
        assert!(matches!(report.archive, ArchiveCheckpoint::Unknown { .. }));
        assert!(
            store.list(None).next().await.is_none(),
            "status claimed the uninitialized store"
        );
        let writer_disk = Database::new(Arc::new(InMemory::new()), "orders".into(), [24; 32]);
        archive::prepare_fixed_writer(&writer_disk, &backup, None, writer.as_str()).await?;
        let report = replica.diagnostics().await;
        let peer = report
            .members
            .iter()
            .find(|member| member.node == writer.as_str())
            .unwrap();
        assert!(peer.status.is_none());
        assert!(peer.error.as_deref().unwrap().contains("503"));
        assert!(matches!(
            report.archive,
            ArchiveCheckpoint::Archive { revision: 0 }
        ));
        assert!(
            archive::fixed_archive_id(&replica.local_database(), None)
                .await?
                .is_none(),
            "status bound a cold replica"
        );
        server.abort();
        Ok(())
    }

    #[test]
    fn a_peer_must_match_the_database_writer_generation_and_granted_disk() -> Result<()> {
        let node = Url::parse("http://new-writer.test/databases/orders/")?;
        let disk = Uuid::new_v4();
        let archive = Uuid::new_v4();
        let owner = authority::AuthorityState {
            writer: node.clone(),
            generation: 1,
            grant: Some(WriterGrant {
                source: Url::parse("http://old-writer.test/")?,
                source_id: Uuid::new_v4(),
                target: node.clone(),
                target_id: disk,
                generation: 1,
                archive_id: archive,
                receipt: None,
            }),
        };
        let mut reply: PeerStatus = serde_json::from_value(serde_json::json!({
            "node": node, "leader": node, "writer_generation": 1, "disk_id": disk,
            "archive_id": archive, "id": Uuid::new_v4(), "write_ready": true,
            "local_ready": true, "applied_revision": 3, "seed_download_complete": true
        }))?;
        let check = |reply: &PeerStatus| validate(reply, &node, &node, &owner, Some(archive));
        check(&reply)?;
        reply.disk_id = Uuid::new_v4();
        assert!(check(&reply).is_err());
        reply.disk_id = disk;
        reply.archive_id = Some(Uuid::new_v4());
        assert!(check(&reply).is_err());
        reply.archive_id = Some(archive);
        reply.writer_generation = 0;
        assert!(check(&reply).is_err());
        reply.writer_generation = 1;
        reply.leader = "http://other.test/".into();
        assert!(check(&reply).is_err());
        Ok(())
    }

    fn memory_db(key: u8) -> Database {
        Database::new(Arc::new(InMemory::new()), "orders".into(), [key; 32])
    }

    async fn unrelated_writer() -> Result<(Url, JoinHandle<std::io::Result<()>>)> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let writer = Url::parse(&format!("http://{}/", listener.local_addr()?))?;
        let other_disk = memory_db(3);
        archive::prepare_fixed_writer(&other_disk, &memory_db(3), None, writer.as_str()).await?;
        let proof = archive::writer_proof(&other_disk, None).await?;
        let body = serde_json::json!({
            "node": writer, "leader": writer, "id": Uuid::new_v4(), "write_ready": true,
            "disk_id": Uuid::new_v4(), "writer_generation": 0,
            "local_ready": true, "applied_revision": 71, "archived_revision": 71, "seed_download_complete": true
        });
        let online = Router::new().route(
            "/cluster/v1/status",
            get(move || {
                let response = ([(ARCHIVE_PROOF, proof.clone())], axum::Json(body.clone()));
                async move { response }
            }),
        );
        let server = tokio::spawn(axum::serve(listener, online).into_future());
        Ok((writer, server))
    }

    #[tokio::test]
    async fn a_cold_replica_rejects_a_ready_writer_from_another_database() -> Result<()> {
        let (writer, server) = unrelated_writer().await?;
        let dir = tempfile::tempdir()?;
        let replica = Cluster::open_configured(
            memory_db(4),
            ClusterConfig::new(Url::parse("http://replica.test/")?, dir.path(), "token")
                .follow(writer.clone()),
        )?;
        replica.stop_workers().await;
        let report = replica.diagnostics().await;
        let peer = report
            .members
            .iter()
            .find(|member| member.node == writer.as_str())
            .unwrap();
        assert!(peer.status.is_none());
        assert_eq!(
            peer.error.as_deref(),
            Some("could not verify writer archive identity")
        );
        assert!(matches!(report.archive, ArchiveCheckpoint::Unknown { .. }));
        server.abort();
        Ok(())
    }

    #[tokio::test]
    async fn reused_writer_credentials_cannot_replace_a_cold_or_retained_replicas_history()
    -> Result<()> {
        let (writer, server) = unrelated_writer().await?;
        let archive = memory_db(3);
        let original_disk = memory_db(3);
        archive::prepare_fixed_writer(&original_disk, &archive, None, writer.as_str()).await?;
        let dir = tempfile::tempdir()?;
        let config = ClusterConfig::new(Url::parse("http://replica.test/")?, dir.path(), "token")
            .follow(writer.clone());
        let cold = Cluster::open_configured(archive, config.clone())?;
        cold.stop_workers().await;
        let report = cold.diagnostics().await;
        let remote = report
            .members
            .iter()
            .find(|m| m.node == writer.as_str())
            .unwrap();
        assert!(remote.status.is_none());
        assert_eq!(
            remote.error.as_deref(),
            Some("this node could not verify its archive identity")
        );
        assert!(matches!(
            report.archive,
            ArchiveCheckpoint::Archive { revision: 0 }
        ));
        assert!(
            archive::fixed_archive_id(&cold.local_database(), None)
                .await?
                .is_none()
        );

        let proof = archive::writer_proof(&original_disk, None).await?;
        let expected = archive::bind_stream(&cold.local_database(), None, None, &proof).await?;
        drop(cold);
        let restarted = Cluster::open_configured(memory_db(3), config)?;
        restarted.stop_workers().await;
        assert!(restarted.status().archive_id.is_none());
        let report = restarted.diagnostics().await;
        let remote = report
            .members
            .iter()
            .find(|m| m.node == writer.as_str())
            .unwrap();
        assert!(remote.status.is_none());
        assert_eq!(
            remote.error.as_deref(),
            Some("peer is bound to a different archive")
        );
        let local = report
            .members
            .iter()
            .find(|m| m.node == report.node)
            .unwrap();
        assert_eq!(local.status.as_ref().unwrap().archive_id, Some(expected));
        assert!(matches!(report.archive, ArchiveCheckpoint::Unknown { .. }));
        server.abort();
        Ok(())
    }

    #[tokio::test]
    async fn a_persisted_grant_rejects_a_different_empty_archive_after_marker_loss() -> Result<()> {
        let (writer, server) = unrelated_writer().await?;
        let archive = memory_db(3);
        archive::prepare_fixed_writer(&memory_db(3), &archive, None, writer.as_str()).await?;
        let origin = Url::parse("http://original.test/")?;
        let dir = tempfile::tempdir()?;
        let node = Cluster::open_configured(
            archive,
            ClusterConfig::new(Url::parse("http://replica.test/")?, dir.path(), "token")
                .follow(origin.clone()),
        )?;
        node.stop_workers().await;
        node.0.state.authority.observe(
            &WriterGrant {
                source: origin.clone(),
                source_id: Uuid::new_v4(),
                target: writer,
                target_id: Uuid::new_v4(),
                archive_id: Uuid::new_v4(),
                generation: 1,
                receipt: None,
            },
            &origin,
        )?;
        let report = node.diagnostics().await;
        assert!(
            matches!(report.archive, ArchiveCheckpoint::Unknown { reason } if reason.contains("differs"))
        );
        assert!(!node.leader_ready().await);
        assert!(
            archive::fixed_archive_id(&node.local_database(), None)
                .await?
                .is_none()
        );
        server.abort();
        Ok(())
    }
}
