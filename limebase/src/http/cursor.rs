//! Read-only reports produce rows as the client reads. If the baton or commit
//! header depends on execution, spool large results until both are known.
mod spool;
use spool::EncryptedSpool;
use std::{io, sync::Arc};

use anyhow::Result;
use axum::{
    Extension, Json,
    body::{Body, Bytes},
    http::{StatusCode, header},
    response::Response,
};
use futures_util::{StreamExt, stream};
use libsql_hrana::proto as p;
use serde::Serialize;
use tokio::sync::mpsc;

use super::{App, Failure, Sessions, StandaloneMinimum, baton_expiry, with_commit_receipt};
use crate::sql::{
    Budget, ResultRows, Session,
    hrana::{Batch, sql_error},
};

// Each cursor holds one pending chunk and room for one more in transit.
// A single NDJSON row can exceed the target size.
const CHUNK_BYTES: usize = 32 * 1024;

pub(super) async fn cursor(
    Extension(app): Extension<App>,
    minimum: StandaloneMinimum,
    Json(request): Json<p::CursorReqBody>,
) -> Result<Response, Failure> {
    let mut budget = Budget::new(app.engine.query_limits());
    if let Err(err) = budget
        .charge(128)
        .and_then(|_| budget.reserve_steps(request.batch.steps.len()))
    {
        use axum::response::IntoResponse;
        return Ok((StatusCode::PAYLOAD_TOO_LARGE, Json(sql_error(err))).into_response());
    }
    let batch = Batch::new(request.batch).map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;
    let app = app.at_minimum(request.baton.as_deref(), minimum).await?;
    let mut session = app.take(request.baton)?;
    let (body, receipt) = if let Some(mut reader) = batch.read_session(&session) {
        let (tx, rx) = mpsc::channel(1);
        let chunks = stream::unfold(rx, |mut rx| async {
            rx.recv().await.map(|bytes| (Ok::<_, io::Error>(bytes), rx))
        });
        // Poll the producer as part of the response body. Dropping the body
        // also drops any pending SQL operation, its rows and its transaction.
        let receipt = session.take_committed_receipt();
        let baton = app.retain_until(session, None);
        let lease = baton.as_ref().map(|id| ReadBaton {
            id: id.clone(),
            sessions: app.sessions.clone(),
        });
        #[cfg(feature = "ha")]
        let local = app.engine.db.native_reader.is_some();
        let produce = async move {
            let _lease = lease;
            let mut writer = CursorWriter::new(Destination::Live(tx));
            writer.execute(batch, &app, &mut reader, budget).await?;
            writer.flush().await
        };
        // The response body is polled on the network runtime, after the
        // handler returns. Keep live replica SQL on the read workers too.
        #[cfg(feature = "ha")]
        let produce = async move {
            if local {
                crate::cluster::NativeRead::run(produce)
                    .await
                    .map_err(io::Error::other)?
            } else {
                produce.await
            }
        };
        let producer =
            stream::once(produce).filter_map(|result| async move { result.err().map(Err) });
        // Poll SQL before the receiver so a chunk it just queued is ready in
        // this same poll. Returning Pending here can flush a tiny HTTP frame
        // and leave the rest of the response waiting for a delayed TCP ACK.
        let entries =
            stream::select_with_strategy(producer, chunks, |_: &mut ()| stream::PollNext::Left);
        (response_body(baton, entries), receipt)
    } else {
        let mut writer = CursorWriter::new(Destination::Spool(None));
        let entries = async {
            writer.execute(batch, &app, &mut session, budget).await?;
            writer.into_spool_body().await
        }
        .await;
        let receipt = session.take_committed_receipt();
        let entries = match entries {
            Ok(entries) => entries,
            // A prior step may already have committed before the spool filled.
            Err(error) => return Ok(with_commit_receipt(failure(error), receipt)),
        };
        (
            response_body(app.retain(session), entries.into_data_stream()),
            receipt,
        )
    };
    Ok(with_commit_receipt(
        ([(header::CONTENT_TYPE, "application/x-ndjson")], body),
        receipt,
    ))
}

// Start the idle timeout after completion or cancellation. A client that has
// already consumed this baton owns its successor, which this guard never touches.
struct ReadBaton {
    id: String,
    sessions: Arc<Sessions>,
}

impl Drop for ReadBaton {
    fn drop(&mut self) {
        if let Some((expiry, _)) = self.sessions.lock().unwrap().get_mut(&self.id) {
            *expiry = Some(baton_expiry());
        }
    }
}

fn response_body<E>(
    baton: Option<String>,
    entries: impl futures_util::Stream<Item = Result<Bytes, E>> + Send + 'static,
) -> Body
where
    E: Into<axum::BoxError>,
{
    let mut line = serde_json::to_vec(&p::CursorRespBody {
        baton,
        base_url: None,
    })
    .expect("serializing cursor header");
    line.push(b'\n');
    Body::from_stream(stream::once(async { Ok(line.into()) }).chain(entries))
}

fn failure(error: io::Error) -> Failure {
    (StatusCode::INTERNAL_SERVER_ERROR, error.to_string())
}

enum Destination {
    Live(mpsc::Sender<Bytes>),
    Spool(Option<Box<EncryptedSpool>>),
}

struct CursorWriter {
    destination: Destination,
    buffer: Vec<u8>,
    failed_steps: Vec<std::ops::Range<u64>>,
    step: usize,
    began: bool,
    first_row: bool,
    output_error: Option<io::Error>,
}

impl CursorWriter {
    fn new(destination: Destination) -> Self {
        Self {
            destination,
            buffer: Vec::new(),
            failed_steps: Vec::new(),
            step: 0,
            began: false,
            first_row: false,
            output_error: None,
        }
    }

    fn line(&mut self, value: impl Serialize) {
        serde_json::to_writer(&mut self.buffer, &value).expect("serializing Hrana entry");
        self.buffer.push(b'\n');
    }

    fn spool_position(&self) -> Option<u64> {
        match &self.destination {
            Destination::Spool(file) => {
                Some(file.as_ref().map_or(0, |f| f.len()) + self.buffer.len() as u64)
            }
            Destination::Live(_) => None,
        }
    }

    async fn flush(&mut self) -> io::Result<()> {
        if self.buffer.is_empty() {
            return Ok(());
        }
        match &mut self.destination {
            Destination::Live(sender) => sender
                .send(std::mem::take(&mut self.buffer).into())
                .await
                .map_err(|_| io::ErrorKind::BrokenPipe)?,
            Destination::Spool(slot) => {
                if slot.is_none() {
                    *slot = Some(Box::new(EncryptedSpool::new()?));
                }
                slot.as_mut()
                    .unwrap()
                    .write_chunks(&mut self.buffer)
                    .await?;
            }
        }
        Ok(())
    }

    async fn execute(
        &mut self,
        batch: Batch,
        app: &App,
        session: &mut Session,
        mut budget: Budget,
    ) -> io::Result<()> {
        let mut steps = batch.into_steps(&app.engine, session).await;
        while let Some((index, stmt)) = steps.next(session) {
            let start = self.spool_position();
            self.step = index;
            self.began = false;
            self.first_row = true;
            let result = match stmt {
                Ok(stmt) => session.stream(&app.engine, stmt, self, &mut budget).await,
                Err(error) => Err(error),
            };
            // A later SQL error can supersede the row callback error. Once
            // the spool failed, stop the batch before running another write.
            if let Some(error) = self.output_error.take() {
                return Err(error);
            }
            steps.record(result.is_ok(), session);
            match result {
                Ok(result) => {
                    if !self.began {
                        self.begin(&result.cols).map_err(io::Error::other)?;
                    }
                    #[derive(Serialize)]
                    struct StepEnd {
                        r#type: &'static str,
                        affected_row_count: u64,
                        last_insert_rowid: Option<String>,
                    }
                    self.line(StepEnd {
                        r#type: "step_end",
                        affected_row_count: result.affected_row_count,
                        last_insert_rowid: result.last_insert_rowid.map(|n| n.to_string()),
                    });
                }
                Err(error) => {
                    // RETURNING can produce rows before an autocommit flush fails.
                    // Keep the step error and all other steps in their original order.
                    if self.began
                        && let (Some(start), Some(end)) = (start, self.spool_position())
                    {
                        self.failed_steps.push(start..end);
                    }
                    self.line(p::CursorEntry::StepError(p::StepErrorEntry {
                        step: index as u32,
                        error: budget.error(error),
                    }));
                }
            }
            if self.buffer.len() >= CHUNK_BYTES || matches!(self.destination, Destination::Live(_))
            {
                self.flush().await?;
            }
        }
        Ok(())
    }

    async fn into_spool_body(self) -> io::Result<Body> {
        let body = match self.destination {
            Destination::Spool(None) => Body::from(self.buffer),
            Destination::Spool(Some(file)) => file.into_body(self.buffer).await?,
            Destination::Live(_) => unreachable!("live output streams directly to the response"),
        };
        Ok(spool::exclude_failed_steps(body, self.failed_steps))
    }
}

impl ResultRows for CursorWriter {
    fn streams_rows(&self) -> bool {
        matches!(self.destination, Destination::Live(_))
    }

    fn begin(&mut self, cols: &[p::Col]) -> Result<()> {
        self.line(p::CursorEntry::StepBegin(p::StepBeginEntry {
            step: self.step as u32,
            cols: cols.to_vec(),
        }));
        self.began = true;
        Ok(())
    }

    async fn row(&mut self, row: p::Row, _: usize) -> Result<()> {
        self.line(p::CursorEntry::Row { row });
        let emit_first_row = self.first_row && matches!(self.destination, Destination::Live(_));
        if (self.buffer.len() >= CHUNK_BYTES || emit_first_row)
            && let Err(error) = self.flush().await
        {
            self.output_error = Some(error);
            anyhow::bail!("could not write cursor output");
        }
        self.first_row = false;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
