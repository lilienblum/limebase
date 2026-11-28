use super::*;
use crate::{Database, Receipt, snapshot::RoutedHead};
use object_store::{ObjectStore, memory::InMemory};
use serde_json::{Value, json};

async fn execute(app: &App, head: Option<RoutedHead>, sql: &[&str]) -> Result<Value> {
    let requests: Vec<_> = sql
        .iter()
        .map(|sql| json!({"type":"execute","stmt":{"sql":sql}}))
        .collect();
    let body = serde_json::from_value(json!({"requests":requests}))?;
    let reply = pipeline(
        Extension(app.clone()),
        head.map(Extension),
        None,
        Json(body),
    )
    .await
    .unwrap();
    Ok(serde_json::from_slice(
        &axum::body::to_bytes(reply.into_body(), 16384).await?,
    )?)
}

#[tokio::test]
async fn routed_read_consumes_the_observation_once_and_rechecks_mismatched_cursors() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let open = || Database::new(store.clone(), "route".into(), [42; 32]);
    let epoch = open().promote(None).await?;
    let db = open().with_primary_epoch(epoch);
    let peer = open().with_primary_epoch(epoch);
    db.execute("CREATE TABLE t AS SELECT 1 AS n", ()).await?;
    let app = Server::new(db.clone(), String::new());
    let read = "SELECT n FROM t";
    let value = |reply: &Value, i: usize| {
        reply["results"][i]["response"]["result"]["rows"][0][0]["value"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    assert_eq!(value(&execute(&app, None, &[read]).await?, 0), "1");
    let (tip, observed) = db.ownership_head().await?.unwrap();
    assert_eq!(observed, Some(epoch));
    peer.execute("UPDATE t SET n=2", ()).await?;

    // A commit between routing and SQL distinguishes a redundant authority
    // probe from opening the exact snapshot verified during this request.
    let reply = execute(&app, Some(db.routed_head(tip)), &[read, read]).await?;
    assert_eq!(value(&reply, 0), "1");
    assert_eq!(value(&reply, 1), "2");
    let (tip, _) = db.ownership_head().await?.unwrap();
    peer.execute("UPDATE t SET n=7", ()).await?;
    let reply = execute(&app, Some(db.routed_head(tip)), &["UPDATE t SET n=?", read]).await?;
    assert_eq!(
        reply["results"][0]["error"]["message"],
        "incorrect number of bound arguments"
    );
    assert_eq!(value(&reply, 1), "7");
    let (tip, _) = db.ownership_head().await?.unwrap();
    let reply = execute(&app, Some(db.routed_head(tip)), &["UPDATE t SET n=3", read]).await?;
    assert_eq!(value(&reply, 1), "3");

    let (tip, _) = db.ownership_head().await?.unwrap();
    store
        .put(
            &db.canonical_record_path(tip.revision + 1),
            b"damaged".as_slice().into(),
        )
        .await?;
    assert!(db.ownership_head().await.is_err());
    for wrong in [
        peer.routed_head(tip),
        db.routed_head(Receipt {
            id: Uuid::new_v4(),
            ..tip
        }),
    ] {
        let reply = execute(&app, Some(wrong), &[read]).await?;
        assert_eq!(reply["results"][0]["type"], "error");
    }
    Ok(())
}
