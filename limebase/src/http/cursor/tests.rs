use super::*;
use crate::{Database, http::Server, object_store::memory::InMemory};
use serde_json::{Value, json};
use std::sync::Arc;

pub(super) fn server() -> App {
    let db = Database::new(Arc::new(InMemory::new()), "cursor".into(), [42; 32]);
    Server::new(db, String::new())
}

async fn request(app: App, steps: Value) -> Response {
    let request =
        serde_json::from_value(json!({"baton": null, "batch": {"steps": steps}})).unwrap();
    cursor(Extension(app), None, Json(request)).await.unwrap()
}

#[tokio::test]
async fn dropping_partially_consumed_report_releases_the_snapshot() -> Result<()> {
    let app = server();
    let db = app.engine.db.clone();
    let response = request(app, json!([{"stmt":{"sql":"WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<8192) SELECT i, zeroblob(512) FROM n"}}])).await;
    let mut body = response.into_body().into_data_stream();
    assert_eq!(
        serde_json::from_slice::<Value>(&body.next().await.unwrap()?)?["baton"],
        Value::Null
    );
    let chunk = body.next().await.unwrap()?;
    let mut entries = serde_json::Deserializer::from_slice(&chunk).into_iter::<Value>();
    assert_eq!(entries.next().unwrap()?["type"], "step_begin");
    assert_eq!(entries.next().unwrap()?["row"][0]["value"], "1");
    assert!(
        db.admission.try_write().is_err(),
        "stream must still hold the snapshot at its first row"
    );
    drop(body);
    assert!(db.admission.try_write().is_ok());
    Ok(())
}

async fn pipeline_baton(app: &App, baton: Option<&str>, requests: Value) -> Result<String> {
    let request = serde_json::from_value(json!({"baton":baton,"requests":requests}))?;
    let response = super::super::pipeline(Extension(app.clone()), None, None, Json(request))
        .await
        .unwrap();
    let json: Value =
        serde_json::from_slice(&axum::body::to_bytes(response.into_body(), 4096).await?)?;
    assert!(
        json["results"]
            .as_array()
            .unwrap()
            .iter()
            .all(|entry| entry["type"] == "ok")
    );
    Ok(json["baton"].as_str().unwrap().to_owned())
}

#[tokio::test]
async fn stored_report_keeps_its_sql_when_the_client_uses_the_rotated_baton() -> Result<()> {
    let app = server();
    let report = "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<?) SELECT i, zeroblob(512) FROM n";
    let updated = report.replace("SELECT i,", "SELECT i+100,");
    let mut baton = pipeline_baton(
        &app,
        None,
        json!([
            {"type":"store_sql","sql_id":7,"sql":report},
            {"type":"store_sql","sql_id":8,"sql":"CREATE TABLE other(id INTEGER)"}
        ]),
    )
    .await?;

    for (round, limit) in [8192, 8192, 2].into_iter().enumerate() {
        let request = json!({
            "baton":baton,"batch":{"steps":[{"stmt":{"sql_id":7,"args":[{"type":"integer","value":limit.to_string()}]}}]}
        });
        let request = serde_json::from_slice(&serde_json::to_vec(&request)?)?;
        let response = cursor(Extension(app.clone()), None, Json(request))
            .await
            .unwrap();
        assert!(
            !response
                .headers()
                .contains_key(crate::http::COMMIT_REVISION)
        );
        let mut body = response.into_body().into_data_stream();
        let header: p::CursorRespBody = serde_json::from_slice(&body.next().await.unwrap()?)?;
        let rotated = header.baton.unwrap();
        assert_ne!(rotated, baton);
        assert!(app.take(Some(baton), WritePolicy::Default).is_err());
        assert!(
            app.sessions.lock().unwrap()[&rotated].0.is_none(),
            "an active report has no idle timeout"
        );
        // Client libraries can issue a continuation before cancelling the old body.
        // Replacing the SQL before its first row exercises independent definitions.
        baton = if round == 0 {
            pipeline_baton(
                &app,
                Some(&rotated),
                json!([
                    {"type":"close_sql","sql_id":7},
                    {"type":"store_sql","sql_id":7,"sql":updated}
                ]),
            )
            .await?
        } else {
            rotated.clone()
        };
        assert!(
            app.engine.db.admission.try_write().is_ok(),
            "header precedes the snapshot"
        );
        let first = body.next().await.unwrap()?;
        let mut entries = serde_json::Deserializer::from_slice(&first).into_iter::<Value>();
        assert_eq!(entries.next().unwrap()?["type"], "step_begin");
        assert_eq!(
            entries.next().unwrap()?["row"][0]["value"],
            if round == 0 { "1" } else { "101" }
        );
        if limit == 8192 {
            assert!(
                app.engine.db.admission.try_write().is_err(),
                "live report holds its snapshot"
            );
        } else {
            let mut rest = Vec::new();
            while let Some(chunk) = body.next().await {
                rest.extend(chunk?);
            }
            let entries: Vec<_> = serde_json::Deserializer::from_slice(&rest)
                .into_iter::<Value>()
                .collect::<Result<_, _>>()?;
            assert_eq!(entries.first().unwrap()["row"][0]["value"], "102");
            assert_eq!(entries.last().unwrap()["type"], "step_end");
        }
        drop(body);
        assert!(app.engine.db.admission.try_write().is_ok());
        if round == 0 {
            assert!(
                app.take(Some(rotated), WritePolicy::Default).is_err(),
                "cancellation must not reinstate a consumed baton"
            );
        } else {
            assert!(
                app.sessions.lock().unwrap()[&rotated]
                    .0
                    .is_some_and(|expiry| expiry > std::time::Instant::now())
            );
        }
    }
    // A stored write still completes before its revision header is emitted.
    let request =
        serde_json::from_value(json!({"baton":baton,"batch":{"steps":[{"stmt":{"sql_id":8}}]}}))?;
    let response = cursor(Extension(app), None, Json(request)).await.unwrap();
    assert!(
        response
            .headers()
            .contains_key(crate::http::COMMIT_REVISION)
    );
    Ok(())
}

#[tokio::test]
async fn mixed_cursor_spools_to_completion_and_keeps_its_write_receipt() -> Result<()> {
    let app = server();
    let response = request(app, json!([
        {"stmt":{"sql":"CREATE TABLE reports(id INTEGER PRIMARY KEY)"}},
        {"stmt":{"sql":"WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<64) INSERT INTO reports SELECT i FROM n RETURNING id, zeroblob(2048)"}},
        {"stmt":{"sql":"INSERT INTO reports VALUES (65),(66) RETURNING CASE WHEN id=66 THEN 1.0e+999 ELSE id END"}},
        {"condition":{"type":"error","step":2},"stmt":{"sql":"SELECT count(*) FROM reports"}}
    ])).await;
    assert!(
        response
            .headers()
            .contains_key(crate::http::COMMIT_REVISION)
    );
    let mut body = response.into_body().into_data_stream();
    let mut bytes = Vec::new();
    let mut chunks = 0;
    while let Some(chunk) = body.next().await {
        let chunk = chunk?;
        assert!(chunk.len() <= CHUNK_BYTES);
        chunks += 1;
        bytes.extend(chunk);
    }
    assert!(chunks > 3);
    let entries: Vec<_> = serde_json::Deserializer::from_slice(&bytes)
        .into_iter::<Value>()
        .collect::<Result<_, _>>()?;
    assert_eq!(entries[0]["baton"], Value::Null);
    assert_eq!(entries[68]["type"], "step_end");
    assert_eq!(entries[68]["last_insert_rowid"], "64");
    assert_eq!(entries[68]["affected_row_count"], 64);
    assert_eq!(entries[71]["type"], "step_error");
    assert_eq!(entries[71]["step"], 2);
    assert_eq!(entries[73]["row"][0]["value"], "64");
    Ok(())
}
