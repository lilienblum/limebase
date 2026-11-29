use super::*;
use axum::{Json, Router, routing::get};
use object_store::{
    memory::InMemory,
    throttle::{ThrottleConfig, ThrottledStore},
};
use std::sync::atomic::AtomicUsize;
use tokio::net::TcpListener;

#[tokio::test]
async fn a_cached_member_can_supply_a_newer_directory_for_routing() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let base = Url::parse(&format!("http://{}/", listener.local_addr()?))?;
    let contact = base.join("contact/")?;
    let ready = base.join("ready/")?;
    let ready_id = Uuid::new_v4();
    let snapshot = |revision, id, url: &Url| ClusterDirectory {
        version: Receipt {
            revision,
            id: Uuid::new_v4(),
        },
        members: BTreeMap::from([(
            id,
            ClusterMember {
                address: Some(url.to_string()),
                voter: true,
            },
        )]),
    };
    let old = snapshot(2, Uuid::new_v4(), &contact);
    let new = snapshot(3, ready_id, &ready);
    let wire = |d: &ClusterDirectory| PeerDirectory {
        deployment: "notes".into(),
        snapshot: d.clone(),
    };
    let fresh_response = serde_json::to_value(wire(&new))?;
    let requests = Arc::new(AtomicUsize::new(0));
    let calls = requests.clone();
    let status = serde_json::json!({
        "deployment": "notes", "id": ready_id, "node": ready.as_str(),
        "leaving": false, "local_ready": true, "applied_revision": 9,
    });
    let app = Router::new()
        .route(
            "/contact/cluster/v1/directory",
            get(move || async move {
                calls.fetch_add(1, Ordering::Relaxed);
                Json(fresh_response)
            }),
        )
        .route(
            "/ready/cluster/v1/status",
            get(move || async move { Json(status) }),
        );
    let server = tokio::spawn(axum::serve(listener, app).into_future());
    let blocked = Arc::new(ThrottledStore::new(
        InMemory::new(),
        ThrottleConfig {
            wait_get_per_call: Duration::from_secs(60),
            ..Default::default()
        },
    ));
    let root = tempfile::tempdir()?;
    let cold = Cluster::open_with_bucket_election(
        Database::new(blocked, object_store::path::Path::from("notes"), [8; 32]),
        root.path(),
        base.join("cold/")?,
        "peers".into(),
    )
    .await?;
    let control = cold.0.state.control();
    for has_authority in [false, true] {
        if has_authority {
            control.observe_directory(Some(Arc::new(snapshot(
                1,
                Uuid::new_v4(),
                &base.join("obsolete/")?,
            ))));
        }
        control.install_hint(wire(&old));
        let before = requests.load(Ordering::Relaxed);
        // The contact in the prior hint publishes the only route to it.
        assert_eq!(cold.resolve_member(ready_id).await.as_ref(), Some(&ready));
        assert_eq!(requests.load(Ordering::Relaxed), before + 1);
        assert_eq!(cold.resolve_member(ready_id).await.as_ref(), Some(&ready));
        assert_eq!(requests.load(Ordering::Relaxed), before + 1);
        assert_eq!(
            control
                .authoritative_directory()
                .map(|d| d.version.revision),
            has_authority.then_some(1)
        );
    }
    server.abort();
    Ok(())
}
