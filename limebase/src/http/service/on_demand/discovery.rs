//! Replicas follow the primary's names over one long poll per node. Names are hints:
//! each mounted database still verifies its own archive and writer before serving SQL.
use std::{
    collections::BTreeSet,
    sync::{Arc, Weak},
    time::Duration,
};

use anyhow::ensure;
use axum::{
    Json, Router,
    extract::{Query, State},
    http::header,
    middleware,
    response::IntoResponse,
    routing::get,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::Catalog;
use crate::cluster::{DatabaseRole, read_control_body};

const PAGE_SIZE: usize = 32;
const LONG_POLL: Duration = Duration::from_secs(25);

#[derive(Clone, Copy, Default, Deserialize, Serialize)]
#[serde(default)]
struct Cursor {
    epoch: Uuid,
    after: usize,
}

#[derive(Deserialize, Serialize)]
struct Page {
    next: Cursor,
    names: Vec<String>,
}

pub(super) fn routes(catalog: &Arc<Catalog>) -> Router<Arc<Catalog>> {
    let Some(config) = catalog.config.cluster.as_ref().filter(|c| !c.single_node) else {
        return Router::new();
    };
    let token = Arc::new(config.replication_token.clone());
    if let DatabaseRole::Replica(primary) = &config.role {
        let mut url = primary.clone();
        url.path_segments_mut()
            .expect("validated peer URL")
            .pop_if_empty()
            .extend(["cluster", "v1", catalog.primitive.segment()]);
        let client = config
            .transport
            .as_ref()
            .expect("shared transport")
            .client();
        let catalog_ref = Arc::downgrade(catalog);
        let token = token.clone();
        let mut lifetime = catalog.names.subscribe();
        tokio::spawn(async move {
            tokio::select! {
                _ = async { while lifetime.changed().await.is_ok() {} } => (),
                _ = follow(catalog_ref, client, url, token) => (),
            }
        });
    }
    Router::new()
        .route(
            &format!("/cluster/v1/{}", catalog.primitive.segment()),
            get(list),
        )
        .route_layer(middleware::from_fn_with_state(
            token,
            crate::http::authorize,
        ))
}

async fn list(
    State(catalog): State<Arc<Catalog>>,
    Query(cursor): Query<Cursor>,
) -> impl IntoResponse {
    let mut names = catalog.names.subscribe();
    let after = if cursor.epoch == catalog.epoch && cursor.after <= names.borrow().len() {
        let _ = tokio::time::timeout(
            LONG_POLL,
            names.wait_for(|names| names.len() > cursor.after),
        )
        .await;
        cursor.after
    } else {
        // A restarted primary can re-open its journals in a different order.
        0
    };
    let names: Vec<_> = names
        .borrow()
        .iter()
        .skip(after)
        .take(PAGE_SIZE)
        .cloned()
        .collect();
    let next = Cursor {
        epoch: catalog.epoch,
        after: after + names.len(),
    };
    (
        [(header::CACHE_CONTROL, "no-store")],
        Json(Page { next, names }),
    )
}

async fn follow(
    catalog: Weak<Catalog>,
    client: reqwest::Client,
    url: url::Url,
    token: Arc<String>,
) {
    let mut cursor = Cursor::default();
    let mut pending = BTreeSet::<crate::cluster::DatabaseName>::new();
    loop {
        let poll = async {
            let mut reply = client
                .get(url.clone())
                .bearer_auth(&*token)
                .query(&cursor)
                .timeout(LONG_POLL + Duration::from_secs(5))
                .send()
                .await?
                .error_for_status()?;
            let page: Page = serde_json::from_slice(&read_control_body(&mut reply).await?)?;
            let start = if cursor.epoch == page.next.epoch {
                cursor.after
            } else {
                0
            };
            ensure!(
                page.names.len() <= PAGE_SIZE
                    && start.checked_add(page.names.len()) == Some(page.next.after),
                "invalid database catalog page"
            );
            anyhow::Ok(page)
        };
        match poll.await {
            Ok(page) => {
                cursor = page.next;
                let Some(catalog) = catalog.upgrade() else {
                    return;
                };
                pending.extend(
                    page.names
                        .into_iter()
                        .filter(|n| catalog.allows(n))
                        .filter_map(|n| catalog.primitive.name(&n).ok()),
                );
                for name in std::mem::take(&mut pending) {
                    if let Err(error) = catalog.mount(&name).await {
                        catalog.log_failure(&name, &error);
                        pending.insert(name);
                    }
                }
            }
            Err(_) => tokio::time::sleep(Duration::from_secs(1)).await,
        }
    }
}
