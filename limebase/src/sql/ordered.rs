//! Give complete, row-free write batches ordered private snapshots and one durable
//! publication. Interactive sessions and cursor streams keep their usual admission.
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use libsql_hrana::proto as p;
use tokio::sync::{Semaphore, mpsc, oneshot};
use turso_parser::ast::{Cmd, Stmt, TransactionType};

use super::{
    Engine, MAX_WAITING_BATCHES, WRITE_PERMITS,
    hrana::{Batch, MAX_BATCH_WAIT, condition, sql_error},
    parameters, parse_one, run_statement,
};
use crate::{Database, Receipt, publication::ExclusiveGroup};

#[cfg(all(test, feature = "http"))]
mod tests;

pub(super) enum Outcome {
    Finished(p::BatchResult, Option<Receipt>),
    Unconfirmed(FailedCommit),
    Direct(Batch),
    Busy(Batch),
}

pub(super) struct FailedCommit {
    result: p::BatchResult,
    commit: usize,
    pub(super) error: crate::Error,
}

impl FailedCommit {
    pub(super) fn into_step_result(mut self) -> p::BatchResult {
        self.result.step_errors[self.commit] = Some(sql_error(self.error.into()));
        self.result
    }
}

struct Job {
    limits: super::QueryLimits,
    batch: Batch,
    commit: usize,

    reply: oneshot::Sender<Outcome>,
    publishing: Arc<Mutex<Option<Receipt>>>,
}

// A timed-out waiter still owns its batch. Only an admitted caller can hand
// SQL to the worker, so a retryable timeout cannot leave a write running.
type Ticket = oneshot::Sender<Option<oneshot::Sender<Job>>>;

pub(super) struct Queue {
    worker: Mutex<Option<Worker>>,
    staging_budget: Duration,
}

impl Default for Queue {
    fn default() -> Self {
        Self {
            worker: Mutex::default(),
            staging_budget: Duration::from_millis(10),
        }
    }
}

struct Worker {
    runtime: tokio::runtime::Id,
    sender: mpsc::Sender<Ticket>,
}

impl Queue {
    fn sender(&self, engine: &Engine) -> mpsc::Sender<Ticket> {
        let mut queue = self.worker.lock().unwrap();
        let runtime = tokio::runtime::Handle::current().id();
        if let Some(worker) = &*queue
            && worker.runtime == runtime
            && !worker.sender.is_closed()
        {
            return worker.sender.clone();
        }
        let (sender, receiver) = mpsc::channel(MAX_WAITING_BATCHES);
        tokio::spawn(run(
            engine.db.clone(),
            engine.exclusive_batches.clone(),
            engine.writers.clone(),
            self.staging_budget,
            receiver,
        ));
        *queue = Some(Worker {
            runtime,
            sender: sender.clone(),
        });
        sender
    }

    pub(super) async fn execute(&self, engine: &Engine, batch: Batch, commit: usize) -> Outcome {
        let Ok(place) = engine.batch_waiters.try_acquire() else {
            return Outcome::Busy(batch);
        };
        let (ticket, admitted) = oneshot::channel();
        if self.sender(engine).try_send(ticket).is_err() {
            return Outcome::Busy(batch);
        }
        let channel = match tokio::time::timeout(MAX_BATCH_WAIT, admitted).await {
            Ok(Ok(Some(channel))) => channel,
            Ok(Ok(None)) => return Outcome::Direct(batch),
            _ => return Outcome::Busy(batch),
        };
        drop(place);
        let count = batch.0.steps.len();
        let (reply, response) = oneshot::channel();
        let publishing = Arc::new(Mutex::new(None));
        if let Err(job) = channel.send(Job {
            limits: engine.query_limits(),
            batch,
            commit,
            reply,
            publishing: publishing.clone(),
        }) {
            return Outcome::Direct(job.batch);
        }
        response.await.unwrap_or_else(|_| {
            let mut result = empty_result(count);
            let attempt = *publishing.lock().unwrap();
            if let Some(receipt) = attempt {
                return Outcome::Unconfirmed(FailedCommit {
                    result,
                    commit,
                    error: crate::Error::OutcomeUnknown {
                        receipt,
                        source: object_store::Error::Generic {
                            store: "ordered publication",
                            source: "write worker stopped before confirming publication".into(),
                        },
                    },
                });
            }
            result.step_errors[0] = Some(sql_error(anyhow::anyhow!(
                "write worker stopped before publication"
            )));
            Outcome::Finished(result, None)
        })
    }
}

async fn admit(ticket: Ticket, deadline: tokio::time::Instant) -> Option<Job> {
    let (send, receive) = oneshot::channel();
    ticket.send(Some(send)).ok()?;
    tokio::time::timeout_at(deadline, receive).await.ok()?.ok()
}

async fn run(
    db: Database,
    turns: Arc<tokio::sync::Mutex<()>>,
    writers: Arc<Semaphore>,
    staging_budget: Duration,
    mut waiting: mpsc::Receiver<Ticket>,
) {
    let mut warm = None;
    loop {
        let first = tokio::select! {
            ticket = waiting.recv() => match ticket {
                Some(ticket) => ticket,
                None => break,
            },
            _ = tokio::time::sleep(Duration::from_secs(5)), if warm.is_some() => {
                warm = None;
                continue;
            }
        };
        if first.is_closed() {
            warm = None;
            continue;
        }
        let _turn = match turns.try_lock() {
            Ok(turn) => turn,
            Err(_) => {
                warm = None;
                turns.lock().await
            }
        };
        let Ok(_exclusive) = writers.clone().try_acquire_many_owned(WRITE_PERMITS) else {
            warm = None;
            let _ = first.send(None);
            continue;
        };
        let Some(job) = admit(first, tokio::time::Instant::now() + MAX_BATCH_WAIT).await else {
            warm = None;
            continue;
        };
        let Ok(mut group) = db.publication_group(warm.take()).await else {
            let _ = job.reply.send(Outcome::Direct(job.batch));
            continue;
        };
        let staged = stage_jobs(&mut group, job, staging_budget, &mut waiting).await;
        if staged.is_empty() {
            continue;
        }
        let publication = reply_after_publication(group.publish_prefix(), staged);
        // Overlap at most one successor per writer turn. Other engine paths can
        // then take their turn, even under sustained ordered-batch traffic.
        if group.reusable() && !group.is_full() {
            tokio::pin!(publication);
            let ticket = tokio::select! {
                biased;
                confirmed = &mut publication => {
                    if confirmed {
                        warm = group.into_warm();
                    }
                    continue;
                }
                ticket = waiting.recv() => ticket,
            };
            let prepare = async {
                if let Some(ticket) = ticket
                    && let Some(job) =
                        admit(ticket, tokio::time::Instant::now() + staging_budget).await
                {
                    return stage_jobs(&mut group, job, staging_budget, &mut waiting).await;
                }
                Vec::new()
            };
            let (confirmed, next) = tokio::join!(publication, prepare);
            if !confirmed {
                // Their numbered slot was never submitted. Discard every
                // private result, including row counts based on the lost prefix.
                for (job, _, _) in next {
                    let _ = job.reply.send(Outcome::Direct(job.batch));
                }
                continue;
            }
            if !next.is_empty() && !reply_after_publication(group.publish_prefix(), next).await {
                continue;
            }
            warm = group.into_warm();
        } else if publication.await {
            warm = group.into_warm();
        }
    }
}

type Staged = (Job, p::BatchResult, Receipt);

async fn stage_jobs(
    group: &mut ExclusiveGroup<'_>,
    job: Job,
    staging_budget: Duration,
    waiting: &mut mpsc::Receiver<Ticket>,
) -> Vec<Staged> {
    let mut next = Some(job);
    let mut staged = Vec::new();
    // Once a member is ready, give queued work a short opportunity to join.
    // This deadline is cooperative while Turso is executing synchronous SQL.
    let mut deadline = None;
    // A failed or abandoned request must not keep the writer turn indefinitely.
    for index in 0..crate::commit_group::WINDOW {
        let Some(job) = next.take() else { break };
        if !job.reply.is_closed() {
            let stage = job.batch.stage(group, job.commit, job.limits);
            let prepared = match deadline {
                Some(end) => tokio::time::timeout_at(end, stage)
                    .await
                    .ok()
                    .and_then(Result::ok),
                None => stage.await.ok(),
            };
            match prepared {
                Some((result, receipt)) => staged.push((job, result, receipt)),
                None => {
                    // Nothing from this request has been published. Execute normally
                    // to preserve SQL error, rollback and open-baton semantics.
                    let _ = job.reply.send(Outcome::Direct(job.batch));
                    break;
                }
            }
        }
        let end = *deadline.get_or_insert_with(|| tokio::time::Instant::now() + staging_budget);
        if group.is_full()
            || index + 1 == crate::commit_group::WINDOW
            || tokio::time::Instant::now() >= end
        {
            break;
        }
        let Ok(ticket) = waiting.try_recv() else {
            break;
        };
        next = admit(ticket, end).await;
    }
    staged
}

async fn reply_after_publication(
    publication: impl Future<Output = crate::Result<()>>,
    staged: Vec<Staged>,
) -> bool {
    for (job, _, receipt) in &staged {
        *job.publishing.lock().unwrap() = Some(*receipt);
    }
    let publication = publication.await.map_err(Arc::new);
    for (index, (job, mut result, receipt)) in staged.into_iter().enumerate() {
        let outcome = match &publication {
            Ok(()) => Outcome::Finished(result, Some(receipt)),
            Err(error)
                if index > 0 && !matches!(error.as_ref(), crate::Error::OutcomeUnknown { .. }) =>
            {
                // No member was published. Re-evaluate against canonical history so
                // this client's result cannot expose an unpublished predecessor.
                Outcome::Direct(job.batch)
            }
            Err(error) => {
                if index > 0 {
                    result = empty_result(job.batch.0.steps.len());
                }
                let failure = job.batch.failed_commit(
                    result,
                    job.commit,
                    crate::publication::member_error(error.clone(), receipt),
                );
                if matches!(failure.error, crate::Error::OutcomeUnknown { .. }) {
                    Outcome::Unconfirmed(failure)
                } else {
                    Outcome::Finished(failure.into_step_result(), None)
                }
            }
        };
        let _ = job.reply.send(outcome);
    }
    publication.is_ok()
}

fn empty_result(n: usize) -> p::BatchResult {
    p::BatchResult {
        step_results: vec![None; n],
        step_errors: vec![None; n],
        ..Default::default()
    }
}

impl Batch {
    fn failed_commit(
        &self,
        mut result: p::BatchResult,
        commit: usize,
        error: crate::Error,
    ) -> FailedCommit {
        result.step_results[commit] = None;
        if let Some(rollback) = self.0.steps.get(commit + 1) {
            // Every SQL step before COMMIT succeeded, even if a later member
            // must withhold provisional row counts after an ambiguous publication.
            let mut outcomes = vec![Some(true); commit + 1];
            outcomes[commit] = Some(false);
            if rollback
                .condition
                .as_ref()
                .is_none_or(|c| condition(c, &outcomes, true))
            {
                result.step_errors[commit + 1] =
                    Some(sql_error(anyhow::anyhow!("no transaction is active")));
            }
        }
        FailedCommit {
            result,
            commit,
            error,
        }
    }

    // Verify the success path only. Any private SQL failure goes back through
    // the full Hrana interpreter before the caller can observe a result.
    pub(super) fn groupable_commit(&self) -> Option<usize> {
        let steps = &self.0.steps;
        const MAX_GROUP_STEPS: usize = 64;
        if !(3..=MAX_GROUP_STEPS).contains(&steps.len()) || steps[0].condition.is_some() {
            return None;
        }
        let mut outcomes = [None; MAX_GROUP_STEPS];
        let mut commit = None;
        for (i, step) in steps.iter().enumerate() {
            let stmt = &step.stmt;
            if stmt.sql_id.is_some() {
                return None;
            }
            let cmd = parse_one(stmt.sql.as_deref()?).ok()?;
            let enabled = step
                .condition
                .as_ref()
                .is_none_or(|c| condition(c, &outcomes[..i], i == 0 || commit.is_some()));
            match cmd {
                Cmd::Stmt(Stmt::Begin {
                    typ: Some(TransactionType::Immediate | TransactionType::Exclusive),
                    ..
                }) if i == 0 && stmt.args.is_empty() && stmt.named_args.is_empty() => (),
                Cmd::Stmt(Stmt::Insert { returning, .. } | Stmt::Delete { returning, .. })
                    if i > 0 && enabled && commit.is_none() && returning.is_empty() => {}
                Cmd::Stmt(Stmt::Update(update))
                    if i > 0 && enabled && commit.is_none() && update.returning.is_empty() => {}
                Cmd::Stmt(Stmt::Commit { .. })
                    if i >= 2
                        && enabled
                        && commit.is_none()
                        && stmt.args.is_empty()
                        && stmt.named_args.is_empty() =>
                {
                    commit = Some(i)
                }
                Cmd::Stmt(Stmt::Rollback {
                    savepoint_name: None,
                    ..
                }) if commit == i.checked_sub(1)
                    && !enabled
                    && i + 1 == steps.len()
                    && stmt.args.is_empty()
                    && stmt.named_args.is_empty() => {}
                _ => return None,
            }
            outcomes[i] = enabled.then_some(true);
        }
        commit
    }

    async fn stage(
        &self,
        group: &mut ExclusiveGroup<'_>,
        commit: usize,
        limits: super::QueryLimits,
    ) -> anyhow::Result<(p::BatchResult, Receipt)> {
        let tx = group.begin_next().await?;
        let mut result = empty_result(self.0.steps.len());
        result.step_results[0] = Some(p::StmtResult::default());
        for (index, step) in self.0.steps[1..commit].iter().enumerate() {
            let stmt = &step.stmt;
            let sql = stmt.sql.as_deref().expect("checked SQL text");
            let cmd = parse_one(sql)?;
            limits.check_args(stmt)?;
            let value = run_statement(
                &tx,
                sql,
                &cmd,
                parameters(sql, &cmd, &stmt.args, &stmt.named_args)?,
                false,
                &mut super::limits::Output {
                    budget: &mut super::Budget::new(limits),
                    sink: &mut Vec::new(),
                },
            )
            .await?;
            anyhow::ensure!(tx.is_active()?, "transaction ended while staging a write");
            result.step_results[index + 1] = Some(value);
        }
        let receipt = group.stage(tx).await?;
        result.step_results[commit] = Some(p::StmtResult::default());
        Ok((result, receipt))
    }
}
