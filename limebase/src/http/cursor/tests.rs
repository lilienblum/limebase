use super::*;
use crate::{Database, http::Server, object_store::memory::InMemory};
use serde_json::{Value, json};
use std::sync::Arc;

pub(super) fn server() -> App {
    let db = Database::new(Arc::new(InMemory::new()), "cursor".into(), [42; 32]);
    Server::new(db, String::new())
}

async fn request(app: App, steps: Value) -> Response {
    let bytes = serde_json::to_vec(&json!({"baton": null, "batch": {"steps": steps}})).unwrap();
    let request = serde_json::from_slice(&bytes).unwrap();
    cursor(Extension(app), StandaloneMinimum(None), Json(request))
        .await
        .unwrap()
}

#[tokio::test]
async fn live_cursor_returns_the_next_ready_chunk_without_yielding() -> Result<()> {
    use futures_util::FutureExt;

    let response = request(
        server(),
        json!([{"stmt":{"sql":"SELECT 1 UNION ALL SELECT 2"}}]),
    )
    .await;
    let mut body = response.into_body().into_data_stream();
    let _header = body.next().await.unwrap()?;
    let _first_row = body.next().await.unwrap()?;
    // Reading the first row frees the channel slot for the already prepared tail.
    let tail = body
        .next()
        .now_or_never()
        .expect("ready rows should not force an HTTP flush")
        .unwrap()?;
    let mut entries = serde_json::Deserializer::from_slice(&tail).into_iter::<Value>();
    assert_eq!(entries.next().unwrap()?["row"][0]["value"], "2");
    assert_eq!(entries.next().unwrap()?["type"], "step_end");
    Ok(())
}

#[tokio::test]
async fn dropping_partially_consumed_report_releases_the_snapshot() -> Result<()> {
    let app = server();
    let db = app.engine.db.clone();
    let before = Arc::strong_count(&db.store);
    let response = request(app.clone(), json!([{"stmt":{"sql":"WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<8192) SELECT i, zeroblob(512) FROM n"}}])).await;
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
        Arc::strong_count(&db.store) > before,
        "stream must still hold the snapshot at its first row"
    );
    drop(body);
    assert_eq!(Arc::strong_count(&db.store), before);
    Ok(())
}

async fn pipeline_baton(app: &App, baton: Option<&str>, requests: Value) -> Result<String> {
    let request = serde_json::from_value(json!({"baton":baton,"requests":requests}))?;
    let response = super::super::pipeline::<false>(
        Extension(app.clone()),
        StandaloneMinimum(None),
        Json(request),
    )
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
        let response = cursor(
            Extension(app.clone()),
            StandaloneMinimum(None),
            Json(request),
        )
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
        assert!(app.take(Some(baton)).is_err());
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
        let first = body.next().await.unwrap()?;
        let mut entries = serde_json::Deserializer::from_slice(&first).into_iter::<Value>();
        assert_eq!(entries.next().unwrap()?["type"], "step_begin");
        assert_eq!(
            entries.next().unwrap()?["row"][0]["value"],
            if round == 0 { "1" } else { "101" }
        );
        if limit != 8192 {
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
        if round == 0 {
            assert!(
                app.take(Some(rotated)).is_err(),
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
    let response = cursor(Extension(app), StandaloneMinimum(None), Json(request))
        .await
        .unwrap();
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
    assert_eq!(entries[69]["type"], "step_error");
    assert_eq!(entries[69]["step"], 2);
    assert_eq!(entries[70]["step"], 3);
    assert_eq!(entries[71]["row"][0]["value"], "64");
    assert_eq!(entries[72]["type"], "step_end");
    assert_eq!(entries.len(), 73);
    Ok(())
}

#[tokio::test]
async fn failed_watermark_flush_discards_spooled_returning_rows() -> Result<()> {
    use crate::http::{COMMIT_ID, COMMIT_REVISION};
    use std::sync::atomic::{AtomicUsize, Ordering};

    let dir = tempfile::tempdir()?;
    let db = Database::new_local(
        Arc::new(crate::open_local_store(dir.path())?),
        "cursor".into(),
        [42; 32],
    )
    .with_paged_checkpoints();
    db.execute("CREATE TABLE orders(id INTEGER PRIMARY KEY)", ())
        .await?;
    let app = Server::new(db.clone(), String::new());
    // The database writes one integer. Only the returned value spans spool frames.
    let insert =
        format!("INSERT INTO orders VALUES (?) RETURNING id, hex(zeroblob({CHUNK_BYTES}))");
    let stmt =
        |id: u64| json!({"stmt":{"sql":insert,"args":[{"type":"integer","value":id.to_string()}]}});
    let control = request(app.clone(), json!([stmt(1)])).await;
    let receipt = db.receipt_at(2).await?.unwrap();
    assert_eq!(control.headers()[COMMIT_REVISION], "2");
    assert_eq!(
        control.headers()[COMMIT_ID].to_str()?,
        receipt.id.to_string()
    );
    let body = axum::body::to_bytes(control.into_body(), 4 * CHUNK_BYTES).await?;
    let control: Vec<_> = serde_json::Deserializer::from_slice(&body)
        .into_iter::<Value>()
        .collect::<Result<_, _>>()?;
    let large_value = "0".repeat(2 * CHUNK_BYTES);
    assert_eq!(control[2]["row"][0]["value"], "1");
    assert_eq!(control[2]["row"][1]["value"], large_value);
    assert_eq!(control[3]["type"], "step_end");

    let segment = db.local_object(&db.record_path(3))?.unwrap().path;
    let flushes = Arc::new(AtomicUsize::new(0));
    *db.publications.local_sync_probe.lock().unwrap() = Some(Arc::new({
        let flushes = flushes.clone();
        move |path, _| {
            // Allow the data barrier, fail the watermark and its confirmation retry,
            // then let the following read use the disk normally again.
            if path == segment && matches!(flushes.fetch_add(1, Ordering::Relaxed), 1 | 2) {
                return Err(io::Error::other("injected final watermark flush failure"));
            }
            Ok(())
        }
    }));
    let response = request(
        app,
        json!([
            {"stmt":{"sql":format!("SELECT hex(zeroblob({CHUNK_BYTES}))")}},
            stmt(2),
            {"condition":{"type":"error","step":1},"stmt":{"sql":"SELECT 'after'"}}
        ]),
    )
    .await;
    assert!(!response.headers().contains_key(COMMIT_REVISION));
    assert!(!response.headers().contains_key(COMMIT_ID));
    assert!(flushes.load(Ordering::Relaxed) >= 3);
    let body = axum::body::to_bytes(response.into_body(), 8 * CHUNK_BYTES).await?;
    let entries: Vec<_> = serde_json::Deserializer::from_slice(&body)
        .into_iter::<Value>()
        .collect::<Result<_, _>>()?;
    let types: Vec<_> = entries[1..]
        .iter()
        .map(|entry| entry["type"].as_str().unwrap())
        .collect();
    assert_eq!(
        types,
        [
            "step_begin",
            "row",
            "step_end",
            "step_error",
            "step_begin",
            "row",
            "step_end"
        ]
    );
    assert_eq!(entries[1]["step"], 0);
    assert_eq!(entries[2]["row"][0]["value"], large_value);
    assert_eq!(entries[4]["step"], 1);
    assert_eq!(entries[4]["error"]["code"], "COMMIT_OUTCOME_UNKNOWN");
    assert_eq!(entries[5]["step"], 2);
    assert_eq!(entries[6]["row"][0]["value"], "after");
    Ok(())
}

#[tokio::test]
async fn live_cursor_releases_each_rows_budget() -> Result<()> {
    let db = Database::new(Arc::new(InMemory::new()), "live".into(), [42; 32]).with_query_limits(
        crate::sql::QueryLimits {
            max_result_bytes: 1024,
            ..Default::default()
        },
    );
    let app = Server::new(db, String::new());
    let response = request(app, json!([{"stmt":{"sql":
        "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<100) SELECT zeroblob(512) FROM n"
    }}])).await;
    let mut chunks = response.into_body().into_data_stream();
    let mut count = 0;
    while let Some(chunk) = chunks.next().await {
        let chunk = chunk?;
        assert!(chunk.len() < CHUNK_BYTES + 1024);
        for entry in serde_json::Deserializer::from_slice(&chunk).into_iter::<Value>() {
            let entry = entry?;
            assert_ne!(entry["type"], "step_error");
            count += usize::from(entry["type"] == "row");
        }
    }
    assert_eq!(count, 100);
    Ok(())
}

#[tokio::test]
async fn live_cursor_survives_backpressure_longer_than_the_vm_timeout() -> Result<()> {
    use std::time::Duration;

    let db = Database::new(Arc::new(InMemory::new()), "paused".into(), [42; 32]).with_query_limits(
        crate::sql::QueryLimits {
            statement_timeout: Duration::from_millis(250),
            ..Default::default()
        },
    );
    let app = Server::new(db, String::new());
    // Fill several chunks so the producer must wait for the reader.
    let response = request(app.clone(), json!([{"stmt":{"sql":
        "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<100) SELECT zeroblob(2048) FROM n"
    }}])).await;
    let mut chunks = response.into_body().into_data_stream();
    let mut rows = 0;
    while let Some(chunk) = chunks.next().await {
        for entry in serde_json::Deserializer::from_slice(&chunk?).into_iter::<Value>() {
            let entry = entry?;
            assert_ne!(entry["type"], "step_error", "{entry}");
            if entry["type"] == "row" {
                rows += 1;
                if rows == 1 {
                    tokio::time::sleep(Duration::from_millis(400)).await;
                }
            }
        }
    }
    assert_eq!(rows, 100);

    // A client can still see a timeout if producing the next row is expensive.
    let response = request(
        app,
        json!([{"stmt":{"sql":
            "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<100000000)
             SELECT 1 UNION ALL SELECT sum(i) FROM n"
        }}]),
    )
    .await;
    let body = axum::body::to_bytes(response.into_body(), 4096).await?;
    let entries = serde_json::Deserializer::from_slice(&body)
        .into_iter::<Value>()
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(entries[2]["type"], "row");
    assert_eq!(entries[3]["type"], "step_error");
    assert_eq!(entries[3]["error"]["code"], "SQLITE_INTERRUPT");
    Ok(())
}
