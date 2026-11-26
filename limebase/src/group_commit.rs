//! Coalesce independent submissions into one atomic publication.
use std::{
    num::NonZeroUsize,
    sync::{Arc, OnceLock},
    time::Duration,
};

use tokio::sync::{mpsc, oneshot};
use turso::{IntoParams, params::Params};
use turso_parser::{
    ast::{Cmd, Stmt},
    parser::Parser,
};

use crate::{Database, Error, Receipt, Result};

struct Submission {
    sql: String,
    params: Params,
    publishing: Arc<OnceLock<Receipt>>,
    reply: oneshot::Sender<std::result::Result<Receipt, Arc<Error>>>,
}

/// A bounded queue shared by concurrent callers. All writes in one group share
/// a receipt and succeed or fail together. Dropping a waiter does not cancel a write.
#[derive(Clone)]
pub struct GroupWriter(mpsc::Sender<Submission>);

impl GroupWriter {
    /// Start a writer on the current Tokio runtime with timers enabled. A group
    /// closes when it is full or the window after its first submission expires.
    pub fn new(db: Database, max_statements: NonZeroUsize, window: Duration) -> Result<Self> {
        let limit = max_statements.get();
        if limit > tokio::sync::Semaphore::MAX_PERMITS
            || tokio::time::Instant::now().checked_add(window).is_none()
        {
            return Err(Error::Invalid(
                "group size or window exceeds runtime limits".into(),
            ));
        }
        let runtime = tokio::runtime::Handle::try_current()
            .map_err(|_| Error::Invalid("group writer requires a Tokio runtime".into()))?;
        let (send, mut recv) = mpsc::channel(limit);
        runtime.spawn(async move {
            while let Some(first) = recv.recv().await {
                let mut group = vec![first];
                let deadline = tokio::time::Instant::now()
                    .checked_add(window)
                    .unwrap_or_else(tokio::time::Instant::now);
                while group.len() < limit && tokio::time::Instant::now() < deadline {
                    let next = tokio::select! {
                        biased;
                        () = tokio::time::sleep_until(deadline) => break,
                        next = recv.recv() => next,
                    };
                    let Some(next) = next else { break };
                    group.push(next);
                }
                let outcome = publish(&db, &mut group).await.map_err(Arc::new);
                for submission in group {
                    let _ = submission.reply.send(outcome.clone());
                }
            }
        });
        Ok(Self(send))
    }

    /// Submit one INSERT, UPDATE or DELETE. A failed statement rolls back
    /// the entire group. An uncertain publication carries the group's receipt.
    pub async fn execute(
        &self,
        sql: &str,
        params: impl IntoParams,
    ) -> std::result::Result<Receipt, Arc<Error>> {
        let mut parser = Parser::new(sql.as_bytes());
        if !matches!(
            parser.next_cmd(),
            Ok(Some(Cmd::Stmt(
                Stmt::Insert { .. } | Stmt::Update(_) | Stmt::Delete { .. }
            )))
        ) || !matches!(parser.next_cmd(), Ok(None))
        {
            return Err(Arc::new(Error::Invalid(
                "group commit requires one INSERT, UPDATE or DELETE".into(),
            )));
        }
        let params = params.into_params().map_err(Error::from)?;
        let publishing = Arc::new(OnceLock::new());
        let (reply, result) = oneshot::channel();
        let stopped = || Arc::new(Error::Invalid("group writer stopped".into()));
        self.0
            .send(Submission {
                sql: sql.to_owned(),
                params,
                publishing: publishing.clone(),
                reply,
            })
            .await
            .map_err(|_| stopped())?;
        result.await.map_err(|_| match publishing.get() {
            Some(receipt) => Arc::new(Error::GroupInterrupted(*receipt)),
            None => stopped(),
        })?
    }
}

async fn publish(db: &Database, group: &mut [Submission]) -> Result<Receipt> {
    let tx = db.begin().await?;
    for submission in &mut *group {
        tx.execute(
            &submission.sql,
            std::mem::replace(&mut submission.params, Params::None),
        )
        .await?;
    }
    for submission in group {
        let _ = submission.publishing.set(tx.receipt());
    }
    tx.commit().await
}
