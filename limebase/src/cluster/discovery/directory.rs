//! Cached membership and peer address discovery.

use std::{sync::Arc, time::Instant};

use futures_util::{StreamExt, stream};
use reqwest::Url;
use uuid::Uuid;

use super::{Control, PeerDirectory, TICK};
use crate::{ClusterDirectory, ClusterLeadership};

impl Control {
    pub(in crate::cluster) fn directory(&self) -> Option<Arc<ClusterDirectory>> {
        let cache = self.directory.read().unwrap();
        cache.authoritative.clone().or_else(|| cache.hint.clone())
    }

    pub(in crate::cluster) fn membership_lease(&self) -> Option<ClusterLeadership> {
        self.elected.borrow().leadership.clone()
    }

    pub(in crate::cluster) fn observe_directory(&self, next: Option<Arc<ClusterDirectory>>) {
        // A successful directory write may beat an older in-flight GET. An
        // empty lease observation never discards an authenticated routing hint.
        let Some(next) = next else {
            return;
        };
        let mut cache = self.directory.write().unwrap();
        if cache
            .authoritative
            .as_ref()
            .is_none_or(|old| old.version.revision < next.version.revision)
        {
            cache.authoritative = Some(next);
            cache.hint = None;
        }
    }

    pub(in crate::cluster) fn authoritative_directory(&self) -> Option<Arc<ClusterDirectory>> {
        self.directory.read().unwrap().authoritative.clone()
    }

    pub(in crate::cluster) fn routing_hint(&self) -> Option<Arc<ClusterDirectory>> {
        self.directory.read().unwrap().hint.clone()
    }

    pub(super) fn install_hint(&self, response: PeerDirectory) -> Option<Arc<ClusterDirectory>> {
        if response.deployment != self.deployment || response.snapshot.validate().is_err() {
            return None;
        }
        let directory = Arc::new(response.snapshot);
        let mut cache = self.directory.write().unwrap();
        if cache
            .hint
            .as_ref()
            .is_none_or(|d| d.version.revision < directory.version.revision)
        {
            cache.hint = Some(directory.clone());
        }
        Some(directory)
    }

    pub(in crate::cluster) fn peer_addresses(&self) -> Vec<(Uuid, Url)> {
        self.directory()
            .iter()
            .flat_map(|d| d.members.iter())
            .filter(|(id, _)| **id != self.id)
            .filter_map(|(id, m)| Some((*id, Url::parse(m.address.as_deref()?).ok()?)))
            .collect()
    }

    pub(in crate::cluster) fn address(&self, id: Uuid) -> Option<Url> {
        Url::parse(self.directory()?.members.get(&id)?.address.as_deref()?).ok()
    }

    pub(in crate::cluster) fn is_active_voter(&self, directory: &ClusterDirectory) -> bool {
        directory
            .members
            .get(&self.id)
            .is_some_and(|m| m.voter && m.address.as_deref() == Some(self.node.as_str()))
    }

    pub(in crate::cluster) fn hint(&self) {
        let mut last = self.last_hint.lock().unwrap();
        if last.is_none_or(|t| t.elapsed() >= TICK) {
            *last = Some(Instant::now());
            self.hints.send_replace(());
        }
    }

    // A valid response can be used as a provisional route with a direct
    // identity check. Only the bucket's directory may authorize a vote.
    pub(in crate::cluster) async fn refresh_routes(
        &self,
        tried_revision: u64,
    ) -> Option<Arc<ClusterDirectory>> {
        let owner = self
            .elected
            .borrow()
            .leader
            .clone()
            .filter(|l| l != &self.node);
        let mut cached = std::collections::BTreeSet::new();
        // A newer hint can contain a reachable contact absent from the last
        // bucket snapshot. Both sets are valid sources for a routing refresh.
        for directory in [self.authoritative_directory(), self.routing_hint()]
            .into_iter()
            .flatten()
        {
            // An election tick or another lookup may have fetched a new
            // directory while the caller was probing its previous routes.
            if directory.version.revision > tried_revision {
                return Some(directory);
            }
            for (id, member) in &directory.members {
                if *id != self.id
                    && let Some(peer) = member.address.as_ref().and_then(|s| Url::parse(s).ok())
                    && owner.as_ref() != Some(&peer)
                {
                    cached.insert(peer);
                }
            }
        }
        // Prefer the lease owner before probing previously discovered peers.
        for group in [
            owner.into_iter().collect::<Vec<_>>(),
            cached.into_iter().collect(),
        ] {
            let mut replies = stream::iter(group)
                .map(|peer| async move {
                    self.peer_get::<PeerDirectory>(&peer, "cluster/v1/directory")
                        .await
                })
                .buffer_unordered(8);
            while let Some(reply) = replies.next().await {
                if let Some(snapshot) = reply.and_then(|r| self.install_hint(r))
                    && snapshot.version.revision > tried_revision
                {
                    return Some(snapshot);
                }
            }
        }
        None
    }
}
