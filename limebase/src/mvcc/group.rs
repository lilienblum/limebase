//! Admission into a bounded group of independent SQL transactions. The
//! publication worker owns submitted requests even if a client disconnects.
use std::sync::{
    Arc, Weak,
    atomic::{AtomicU64, Ordering},
};

use tokio::sync::{mpsc, oneshot};

use super::{Published, WalCursor, Writer};
use crate::{Database, Error, PreparedCommit, Receipt, Result, Transaction};

pub(super) struct Queue {
    runtime: tokio::runtime::Id,
    sender: mpsc::Sender<Request>,
}

struct Request {
    tx: Transaction,
    reply: Reply,
}

struct Reply {
    channel: oneshot::Sender<Result<Receipt>>,
    assigned: Arc<AtomicU64>,
}

impl Writer {
    async fn prepare_member(
        &self,
        mut tx: Transaction,
        wal: &mut WalCursor,
        parent: Option<Receipt>,
        revision: u64,
    ) -> std::result::Result<PreparedCommit, (Error, bool)> {
        tx.receipt.revision = revision;
        if let Err(err) = tx.connection.execute("COMMIT", ()).await {
            self.note_sql_error(&err);
            let retire = !crate::sql::is_write_conflict(&err);
            return Err((err.into(), retire));
        }
        self.checkpoint_member(tx, wal, parent)
            .await
            .map_err(|err| (err, true))
    }
}

async fn run(writer: Weak<Writer>, mut rx: mpsc::Receiver<Request>) {
    while let Some(first) = rx.recv().await {
        let Some(writer) = writer.upgrade() else {
            break;
        };
        // Let other ready transactions reach the queue without imposing a
        // collection delay on a lone writer or requiring a runtime timer.
        tokio::task::yield_now().await;
        writer.process(first, Some(&mut rx)).await;
    }
}

impl Writer {
    fn queue(self: &Arc<Self>) -> Option<mpsc::Sender<Request>> {
        let runtime = tokio::runtime::Handle::try_current().ok()?;
        let mut queue = self.commits.lock().unwrap();
        if let Some(queue) = queue.as_ref()
            && queue.runtime == runtime.id()
            && !queue.sender.is_closed()
        {
            return Some(queue.sender.clone());
        }
        let (sender, receiver) = mpsc::channel(64);
        runtime.spawn(run(Arc::downgrade(self), receiver));
        *queue = Some(Queue {
            runtime: runtime.id(),
            sender: sender.clone(),
        });
        Some(sender)
    }

    pub(crate) async fn submit(self: &Arc<Self>, tx: Transaction) -> Result<Receipt> {
        if !tx.is_active()? {
            return Err(Error::Invalid("concurrent transaction has ended".into()));
        }
        let id = tx.receipt.id;
        let assigned = Arc::new(AtomicU64::new(0));
        let (reply, result) = oneshot::channel();
        let request = Request {
            tx,
            reply: Reply {
                channel: reply,
                assigned: assigned.clone(),
            },
        };
        if let Some(commits) = self.queue() {
            if let Err(unsent) = commits.send(request).await {
                self.process(unsent.0, None).await;
            }
        } else {
            self.process(request, None).await;
        }
        result.await.map_err(|_| {
            let revision = assigned.load(Ordering::Acquire);
            if revision == 0 {
                Error::Invalid("commit worker stopped before publication".into())
            } else {
                Error::OutcomeUnknown {
                    receipt: Receipt { revision, id },
                    source: object_store::Error::Generic {
                        store: "group publication",
                        source: "commit worker stopped during publication".into(),
                    },
                }
            }
        })?
    }

    async fn process(&self, first: Request, mut more: Option<&mut mpsc::Receiver<Request>>) {
        let mut guard = self.published.lock().await;
        let Some(mut state) = guard.take() else {
            let _ = first
                .reply
                .channel
                .send(Err(Error::Conflict(first.tx.receipt.revision)));
            return;
        };
        let next = match state.next_revision() {
            Ok(revision) => revision,
            Err(e) => {
                let _ = first.reply.channel.send(Err(e));
                return;
            }
        };
        let limit = crate::commit_group::capacity(next);
        let mut prepared = Vec::new();
        let mut replies = Vec::new();
        let mut parent = state.history.last().map(|r| r.receipt);
        let mut pending = Some(first);
        let mut retired = false;
        while let Some(Request { tx, mut reply }) = pending.take() {
            if !reply.channel.is_closed() {
                let staging =
                    self.prepare_member(tx, &mut state.wal, parent, next + prepared.len() as u64);
                // A cancelled private commit invalidates this writer. The
                // earlier, fully prepared members can still publish.
                tokio::select! {
                    biased;
                    _ = reply.channel.closed() => retired = true,
                    result = staging => match result {
                        Ok(commit) => {
                            parent = Some(commit.record.receipt);
                            prepared.push(commit);
                            replies.push(reply);
                        }
                        Err((err, retire)) => {
                            retired = retire;
                            let _ = reply.channel.send(Err(err));
                        }
                    }
                }
            }
            if retired || prepared.len() == limit || parent.is_some_and(|p| p.revision == u64::MAX)
            {
                break;
            }
            pending = more.as_mut().and_then(|rx| rx.try_recv().ok());
        }

        if !prepared.is_empty() {
            if !publish(&mut prepared, &mut replies).await {
                return;
            }
            for (reply, member) in replies.into_iter().zip(prepared) {
                let receipt = member.record.receipt;
                if !retired && state.advance(member).is_err() {
                    retired = true;
                }
                let _ = reply.channel.send(Ok(receipt));
            }
        }
        if !retired {
            *guard = Some(state);
        }
    }
}

// Wait for the durable publication before releasing any successful receipt.
// A cancelled singleton can retire immediately. Other group members continue
// to own their shared publication when one client disconnects.
async fn publish(prepared: &mut [PreparedCommit], replies: &mut Vec<Reply>) -> bool {
    for (member, reply) in prepared.iter().zip(replies.iter()) {
        reply
            .assigned
            .store(member.record.receipt.revision, Ordering::Release);
    }
    let publication = PreparedCommit::publish_group(prepared);
    if let [reply] = replies.as_mut_slice() {
        let result = tokio::select! {
            _ = reply.channel.closed() => return false,
            result = publication => result,
        };
        if let Err(error) = result {
            let _ = replies.pop().unwrap().channel.send(Err(error));
            return false;
        }
    } else if let Err(error) = publication.await {
        let cause = Arc::new(error);
        for (member, reply) in prepared.iter().zip(replies.drain(..)) {
            let _ = reply
                .channel
                .send(Err(member_error(cause.clone(), member.record.receipt)));
        }
        return false;
    }
    true
}

impl Published {
    fn advance(&mut self, commit: PreparedCommit) -> Result<()> {
        let db = &commit.db;
        if let Some(index) = &db.publications.index.lock().unwrap().completed {
            self.history.adopt_recovery_index(index);
        }
        db.read_cache
            .lock()
            .unwrap()
            .follow_writer_parent(&self.history);
        let index_due = Database::index_due(&commit.record);
        self.history.push(commit.record)?;
        if index_due {
            db.schedule_recovery_index(&self.history);
            self.history.compact_to_tip(db)
        } else {
            self.history.compact(db)
        }
    }
}

fn member_error(cause: Arc<Error>, receipt: Receipt) -> Error {
    match cause.as_ref() {
        Error::Conflict(revision) => Error::Conflict(*revision),
        #[cfg(feature = "cluster")]
        Error::UploadBacklog => Error::UploadBacklog,
        Error::Fenced { expected, current } => Error::Fenced {
            expected: *expected,
            current: *current,
        },
        Error::OutcomeUnknown { .. } => Error::OutcomeUnknown {
            receipt,
            source: object_store::Error::Generic {
                store: "group publication",
                source: Box::new(cause),
            },
        },
        Error::Invalid(reason) => Error::Invalid(reason.clone()),
        _ => Error::Storage(object_store::Error::Generic {
            store: "group publication",
            source: Box::new(cause),
        }),
    }
}
