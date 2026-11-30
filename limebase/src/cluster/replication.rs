//! Local snapshot health checks run independently of replication.
use super::*;

// Keep disk availability independent of a pending peer request or bucket
// operation. An idle, fully caught-up replica can lose its disk as well.
pub(super) async fn monitor_local_storage(state: Arc<Shared>, probe_replica: bool) {
    let mut ticks = tokio::time::interval(IDLE_INTERVAL);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        ticks.tick().await;
        state.local_reads.sweep();
        state.bucket_reads.sweep();
        if !probe_replica {
            continue;
        }
        let position = *state.position.borrow();
        if let Some(position) = position {
            *state.local_probe_started.lock().unwrap() = Some(Instant::now());
            let _ = state.local.check_replica_storage(position).await;
            *state.local_probe_started.lock().unwrap() = None;
        }
    }
}
