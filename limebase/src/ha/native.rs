//! Trusted, in-process access to the same mounts and Raft group as the router.
use super::{
    DatabaseName, Receipt, Topology,
    consensus::Status,
    service::{Mount, Node},
};
use crate::{Error, QueryRows};
use anyhow::{Context, Result, ensure};
use reqwest::Url;
use std::sync::{Arc, Weak};
use turso::IntoParams;

/// A leader-only operation was sent to another member. The address is a hint
/// from the last election. No SQL has been executed for this request.
#[derive(Debug, thiserror::Error)]
#[error("local node is not the leader")]
pub struct NotLeader {
    pub leader: Option<Url>,
}

/// The pinned local view has not reached the required application revision.
#[derive(Debug, thiserror::Error)]
#[error("local revision {current} is below the required revision {required}")]
pub struct ReplicaBehind {
    pub current: u64,
    pub required: u64,
}

/// A named SQL database on one running node. Clones follow changes of role
/// and installed snapshot. The router owns the node's lifetime.
#[derive(Clone)]
pub struct ClusterDatabase {
    node: Weak<Node>,
    name: DatabaseName,
}

impl Topology {
    /// Open a native SQL handle for a trusted caller in this process.
    /// Attach one voter, learner or read replica to this topology first.
    /// Uses the same database allowlist as HTTP. No client token is required.
    pub fn database(&self, name: &str) -> Result<ClusterDatabase> {
        let name = name.parse()?;
        let node = self.local_node()?;
        ensure!(node.allows(&name), "database is not enabled on this node");
        Ok(ClusterDatabase {
            node: Arc::downgrade(&node),
            name,
        })
    }
}

impl ClusterDatabase {
    fn node(&self) -> Result<Arc<Node>> {
        self.node
            .upgrade()
            .context("local cluster node has stopped")
    }

    async fn leader(&self, node: &Arc<Node>) -> Result<Mount> {
        let status = Status::observe(&node.group.status);
        if !status.ready {
            return Err(NotLeader {
                leader: node.topology.describe(status).leader,
            }
            .into());
        }
        node.group.barrier(status.term).await?;
        let mount = node.mount(&self.name, false, status.term).await?;
        let current = Status::observe(&node.group.status);
        ensure!(
            current.ready && current.term == status.term,
            "leadership changed"
        );
        Ok(mount)
    }

    /// Read a committed local snapshot. It may lag the leader. No forwarding
    /// or quorum check. A rebuilding replica returns [Error::ReplicaWarming].
    pub async fn query_local(&self, sql: &str, params: impl IntoParams) -> Result<ClusterRows> {
        self.query_local_at_least(0, sql, params).await
    }

    /// Require a minimum revision on the snapshot used by this query.
    /// Returns [ReplicaBehind] immediately if the mounted view is too old.
    pub async fn query_local_at_least(
        &self,
        revision: u64,
        sql: &str,
        params: impl IntoParams,
    ) -> Result<ClusterRows> {
        let node = self.node()?;
        let status = Status::observe(&node.group.status);
        ensure!(!status.stopped, "local cluster node has stopped");
        if status.replica_lag_entries.is_some_and(|lag| lag > 0) {
            return Err(Error::ReplicaWarming.into());
        }
        // A local read must never initialize a writer or publish a new image.
        // Reuse an active leader's gated read pool when one already exists.
        let mount = if status.ready
            && let Some(writer) = node.active_writer(&self.name.mount_path()).await
        {
            writer
        } else {
            node.mount(&self.name, true, status.term).await?
        };
        ClusterRows::open(mount, revision, sql, params).await
    }

    /// Read on the elected leader after quorum confirmation. Returns
    /// [NotLeader] on a follower or independent reader. Never forwards.
    pub async fn query(&self, sql: &str, params: impl IntoParams) -> Result<ClusterRows> {
        let node = self.node()?;
        let mount = self.leader(&node).await?;
        ClusterRows::open(mount, 0, sql, params).await
    }

    /// Commit one write statement through the local leader's Raft publisher.
    /// Use [Self::query] for read-only statements.
    /// Independent DML can commit together. A write conflict is returned to
    /// the caller. Schema changes require exclusive access.
    /// Never retries a statement or forwards it. An [Error::OutcomeUnknown]
    /// requires reconciliation before retrying the write.
    pub async fn execute(&self, sql: &str, params: impl IntoParams) -> Result<Receipt> {
        let node = self.node()?;
        let mount = self.leader(&node).await?;
        let app = mount.sql.as_ref().context("missing SQL engine")?;
        app.engine.execute_cluster(sql, params).await
    }
}

/// A streaming SQL result pinned to a single committed cluster snapshot.
/// Exhaust or drop the rows to release the snapshot.
pub struct ClusterRows {
    rows: QueryRows,
    receipt: Option<Receipt>,
    // Keep the mount leased even if the application parks the cursor.
    mount: Option<Mount>,
}

impl ClusterRows {
    async fn open(
        mut mount: Mount,
        minimum: u64,
        sql: &str,
        params: impl IntoParams,
    ) -> Result<Self> {
        mount.db.read_only = true;
        let tx = mount.db.begin().await?;
        let receipt = tx.parent;
        let current = receipt.map_or(0, |r| r.revision);
        if current < minimum {
            return Err(ReplicaBehind {
                current,
                required: minimum,
            }
            .into());
        }
        mount.db.query_limits.apply(&tx.connection)?;
        let rows = tx.into_query_rows(sql, params, true).await?;
        Ok(Self {
            rows,
            receipt,
            mount: Some(mount),
        })
    }

    /// The last committed write visible in these rows. An empty database
    /// has no receipt. Available even after the cursor is exhausted.
    pub fn receipt(&self) -> Option<Receipt> {
        self.receipt
    }

    pub fn columns(&self) -> Vec<turso::Column> {
        self.rows.columns()
    }

    pub async fn next(&mut self) -> crate::Result<Option<turso::Row>> {
        let result = self.rows.next().await;
        if !matches!(result, Ok(Some(_))) {
            self.mount = None;
        }
        result
    }
}
