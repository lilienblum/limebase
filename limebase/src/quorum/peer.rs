//! Each peer has bounded, independent capacity for control and bulk traffic.
//! Raft validates term and log position on receipt, including reordered RPCs.
use super::{
    Event, Network,
    snapshot::{self, Outbound},
};
use futures_util::{StreamExt, stream::FuturesUnordered};
use raft::eraftpb::MessageType;
use std::sync::Arc;
use tokio::sync::mpsc;

pub(super) struct Sender {
    control: mpsc::Sender<Outbound>,
    data: mpsc::Sender<Outbound>,
}

pub(super) struct Receiver {
    control: mpsc::Receiver<Outbound>,
    data: mpsc::Receiver<Outbound>,
}

pub(super) fn channel() -> (Sender, Receiver) {
    let (control, control_rx) = mpsc::channel(32);
    let (data, data_rx) = mpsc::channel(32);
    (
        Sender { control, data },
        Receiver {
            control: control_rx,
            data: data_rx,
        },
    )
}

impl Sender {
    pub(super) fn enqueue(&self, m: Outbound) -> bool {
        let lane = match m.message.get_msg_type() {
            MessageType::MsgAppend | MessageType::MsgSnapshot => &self.data,
            _ => &self.control,
        };
        lane.try_send(m).is_ok()
    }
}

impl Receiver {
    pub(super) async fn send(
        mut self,
        network: Arc<Network>,
        url: String,
        feedback: mpsc::WeakSender<Event>,
        id: u64,
    ) {
        // A stalled HTTP connection must not hold every subsequent heartbeat
        // from this peer until its request timeout. Use separate in-flight
        // control RPCs while serializing ordinary log appends to this voter.
        let mut control = FuturesUnordered::new();
        let mut data = FuturesUnordered::new();
        let mut snapshot_task = tokio::task::JoinSet::new();
        let transmit = |message| {
            snapshot::transfer(
                message,
                &network.client,
                &url,
                &network.token,
                network.group,
            )
        };
        loop {
            let event = tokio::select! {
                result = snapshot_task.join_next(), if !snapshot_task.is_empty() => {
                    result.and_then(Result::ok).map(|ok| Event::Snapshot(id, ok))
                }
                result = control.next(), if !control.is_empty() => {
                    result.and_then(Result::err).map(|_| Event::Unreachable(id))
                }
                result = data.next(), if !data.is_empty() => {
                    result.and_then(Result::err).map(|_| Event::Unreachable(id))
                }
                message = self.control.recv(), if control.len() < 4 => {
                    let Some(message) = message else { return };
                    control.push(transmit(message));
                    None
                }
                message = self.data.recv(), if data.is_empty() => {
                    let Some(message) = message else { return };
                    if message.snapshot.is_some() {
                        snapshot_task.abort_all();
                        let (network, url) = (network.clone(), url.clone());
                        snapshot_task.spawn(async move {
                            snapshot::transfer(message, &network.client, &url, &network.token, network.group).await.is_ok()
                        });
                    } else {
                        data.push(transmit(message));
                    }
                    None
                }
            };
            if let Some(event) = event {
                let Some(tx) = feedback.upgrade() else { return };
                if tx.send(event).await.is_err() {
                    return;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::Result;
    use axum::{Router, http::StatusCode, routing::post};
    use bytes::Bytes;
    use raft::eraftpb::Message;
    use tokio::{
        net::TcpListener,
        sync::Semaphore,
        time::{Duration, timeout},
    };

    #[tokio::test]
    async fn heartbeat_reaches_voter_while_previous_heartbeat_and_append_are_held() -> Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}", listener.local_addr()?);
        let (seen, mut arrived) = mpsc::channel(3);
        let held = Arc::new(Semaphore::new(0));
        let gate = held.clone();
        let server = Router::new().route(
            "/",
            post(move |body: Bytes| {
                let (seen, gate) = (seen.clone(), gate.clone());
                async move {
                    let m = super::super::decode::<Message>(&body[33..]).unwrap();
                    let number = m.context[0];
                    seen.send(number).await.unwrap();
                    if number <= 2 {
                        gate.acquire().await.unwrap().forget();
                    }
                    StatusCode::NO_CONTENT
                }
            }),
        );
        let http = tokio::spawn(async move { axum::serve(listener, server).await.unwrap() });
        let network = Arc::new(Network {
            group: [7; 32],
            urls: vec![],
            client: reqwest::Client::builder().no_proxy().build()?,
            token: "test".into(),
        });
        let (feedback, _events) = mpsc::channel(3);
        let (sender, receiver) = channel();
        let worker = tokio::spawn(receiver.send(network, url, feedback.downgrade(), 2));
        for (i, ty) in [
            MessageType::MsgAppend,
            MessageType::MsgHeartbeatResponse,
            MessageType::MsgHeartbeatResponse,
        ]
        .into_iter()
        .enumerate()
        {
            let number = i as u8 + 1;
            let mut message = Message {
                from: 1,
                to: 2,
                context: vec![number],
                ..Default::default()
            };
            message.set_msg_type(ty);
            assert!(sender.enqueue(Outbound {
                message,
                snapshot: None
            }));
            // Both previous HTTP handlers are held until after all three reach
            // the receiver. The peer request timeout is two seconds.
            assert_eq!(
                timeout(Duration::from_secs(1), arrived.recv()).await?,
                Some(number)
            );
        }
        held.add_permits(2);
        drop(sender);
        worker.await?;
        http.abort();
        Ok(())
    }
}
