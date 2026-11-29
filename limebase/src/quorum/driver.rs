use std::{collections::BTreeMap, sync::Arc};

use anyhow::Result;
use openraft::{BasicNode, Config, SnapshotPolicy};

use super::{LocalRaft, MAILBOX, Network, disk::Disk, peer};

const ELECTION_TICKS: usize = 10;
pub(super) const MAX_OBJECT: usize = 32 * 1024 * 1024;

pub(crate) fn campaign_delay_ticks(rank: usize, ranked: usize) -> usize {
    rank * (2 * ELECTION_TICKS) / ranked.max(2)
}

pub(super) async fn start(
    id: u64,
    disk: &Disk,
    network: Arc<Network>,
    campaign_delay_ticks: usize,
) -> Result<LocalRaft> {
    // OpenRaft waits for the old leader's lease (election_timeout_max)
    // and then a randomized election timeout. Keep the combined window
    // within 2s for the first choice and 3.6s for the last.
    let delay = campaign_delay_ticks as u64 * 40;
    let config = Config {
        cluster_name: "limebase".into(),
        // The heartbeat RPC soft deadline is 3/4 of this interval. Allow
        // 180 ms for a reply, including peer processing and network transit.
        heartbeat_interval: 240,
        election_timeout_min: 600 + delay,
        election_timeout_max: 1000 + delay,
        enable_pre_vote: Some(true),
        broadcast_submitted_on_append: Some(true),
        enable_leader_restore: Some(false),
        // On an asymmetric partition, leave enough time for any connected
        // majority to elect, even when it contains the lowest-ranked voters.
        quorum_loss_probe_interval: Some(3600),
        install_snapshot_timeout: 60_000,
        snapshot_policy: SnapshotPolicy::LogsSinceLast(4096),
        // retention::purge schedules each cut through OpenRaft after checking
        // what its in-flight snapshot recipients still need to replay.
        max_in_snapshot_log_to_keep: u64::MAX,
        api_channel_size: Some(MAILBOX as u64),
        ..Default::default()
    }
    .validate()?;

    let members: BTreeMap<_, _> = network
        .urls
        .iter()
        .enumerate()
        .map(|(i, url)| (i as u64 + 1, BasicNode::new(url)))
        .collect();
    let raft = LocalRaft::new(
        id,
        Arc::new(config),
        peer::Factory::new(id, network),
        disk.clone(),
        disk.clone(),
    )
    .await?;
    if id <= members.len() as u64 && !raft.is_initialized().await? {
        // Every enrolled voter gets the identical index-zero membership.
        // A majority can bootstrap with any voter offline. On restart the
        // saved vote, log and membership take precedence over initialization.
        raft.initialize(members).await?;
    }
    Ok(raft)
}
