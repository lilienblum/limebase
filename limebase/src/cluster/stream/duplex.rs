//! One bidirectional RPC per active database on the peer's shared HTTP/2 pool.
//! The next cursor acknowledges a verified, durably installed transfer.
//! The sender holds at most one transfer and never queues a backlog of commits.
use super::*;
use crate::native_archive::peer::MAX_CURSOR;
use bytes::Bytes;
use http_body_util::BodyExt;
use std::{
    io,
    task::{Context as TaskContext, Poll},
};
use tokio::{sync::mpsc, time::timeout};
use tonic::{
    Streaming,
    codegen::{BoxFuture, Service, http},
};
use tonic_prost::ProstCodec;

const CHUNK: usize = 64 * 1024;
const FRAME_LIMIT: usize = CHUNK + 16;
const STALL: Duration = Duration::from_secs(60);

#[derive(Clone, prost::Message)]
struct Cursor {
    #[prost(bytes = "vec", tag = "1")]
    marker: Vec<u8>,
}

#[derive(Clone, prost::Message)]
struct Frame {
    #[prost(oneof = "Part", tags = "1,2,3")]
    part: Option<Part>,
}

#[derive(Clone, prost::Oneof)]
enum Part {
    #[prost(bytes = "bytes", tag = "1")]
    Data(Bytes),
    #[prost(bool, tag = "2")]
    End(bool),
    #[prost(bool, tag = "3")]
    Idle(bool),
}

// Adapt tonic to the existing peer pool so custom roots, proxy settings,
// redirect restrictions and forwarded SQL all use the same connection policy.
struct Peer(Client);

impl Service<http::Request<tonic::body::Body>> for Peer {
    type Response = http::Response<reqwest::Body>;
    type Error = reqwest::Error;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _: &mut TaskContext<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<tonic::body::Body>) -> Self::Future {
        let client = self.0.clone();
        Box::pin(async move {
            let request = request.map(|body| reqwest::Body::wrap_stream(body.into_data_stream()));
            Ok(client.execute(request.try_into()?).await?.into())
        })
    }
}

async fn next_frame(inbound: &mut Streaming<Frame>) -> io::Result<Part> {
    timeout(STALL, inbound.message())
        .await
        .map_err(|err| io::Error::new(io::ErrorKind::TimedOut, err))?
        .map_err(io::Error::other)?
        .and_then(|frame| frame.part)
        .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "missing peer frame"))
}

pub(super) async fn follow(
    state: &Shared,
    url: &Url,
    token: &str,
    cursor: Vec<u8>,
    mut rechecking: bool,
) -> Result<()> {
    let endpoint = state.control_url(url, "stream")?;
    let mut origin = endpoint.clone();
    origin.set_path("/");
    let mut grpc = tonic::client::Grpc::with_origin(
        Peer(state.control.client.as_ref().clone()),
        origin.as_str().parse()?,
    )
    .max_decoding_message_size(FRAME_LIMIT)
    .max_encoding_message_size(MAX_CURSOR + 8);
    let (acks, receiver) = mpsc::channel(1);
    acks.try_send(Cursor { marker: cursor })?;
    let outgoing = stream::unfold(receiver, |mut rx| async move {
        rx.recv().await.map(|message| (message, rx))
    });
    let mut request = tonic::Request::new(outgoing);
    let mut auth = format!("Bearer {token}").parse::<tonic::metadata::AsciiMetadataValue>()?;
    auth.set_sensitive(true);
    request.metadata_mut().insert("authorization", auth);
    let reply = timeout(
        STALL,
        grpc.streaming(
            request,
            endpoint.path().parse()?,
            ProstCodec::<Cursor, Frame>::default(),
        ),
    )
    .await??;
    let proof = reply
        .metadata()
        .get(ARCHIVE_PROOF)
        .context("missing native stream proof")?
        .to_str()?;
    let owner = state.bind_stream(proof).await?;
    let binding = NativeArchive::new(&state.archive, owner);
    let receiver = state.receiver(owner).await?;
    let mut inbound = reply.into_inner();
    loop {
        let first = match next_frame(&mut inbound).await {
            Ok(part) => part,
            Err(err) => {
                // Interpret history errors only after validating the primary proof.
                match err
                    .get_ref()
                    .and_then(|e| e.downcast_ref::<tonic::Status>())
                    .map(tonic::Status::code)
                {
                    Some(tonic::Code::OutOfRange) => {
                        state
                            .rebuilding
                            .store(true, std::sync::atomic::Ordering::Release);
                        anyhow::bail!(crate::native_archive::NativeHistoryExpired);
                    }
                    Some(tonic::Code::FailedPrecondition) => {
                        anyhow::bail!(crate::native_archive::NativeHistoryConflict)
                    }
                    _ => return Err(err.into()),
                }
            }
        };
        match first {
            Part::Idle(true) => {
                ensure!(
                    receiver.tip().is_some(),
                    "idle before initial peer checkpoint"
                );
                complete(state, receiver, rechecking)?;
            }
            Part::Data(bytes) if !bytes.is_empty() => {
                // Only End is EOF. A broken connection, heartbeat, or reordered
                // message cannot make the installer accept a truncated payload.
                receiver
                    .apply_peer(&binding, payload(&mut inbound, bytes).into_async_read())
                    .await?;
                complete(state, receiver, rechecking)?;
                let marker = receiver.peer_cursor(&binding)?;
                timeout(STALL, acks.send(Cursor { marker })).await??;
            }
            _ => anyhow::bail!("invalid opening peer frame"),
        }
        rechecking = false;
    }
}

#[cfg(feature = "http")]
pub(crate) async fn serve_duplex(
    db: Cluster,
    generation: watch::Receiver<Arc<str>>,
    request: axum::extract::Request,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    tonic::server::Grpc::new(ProstCodec::<Frame, Cursor>::default())
        .max_decoding_message_size(MAX_CURSOR + 8)
        .max_encoding_message_size(FRAME_LIMIT)
        .streaming(Subscription(db, generation), request)
        .await
        .into_response()
}

#[cfg(feature = "http")]
struct Subscription(Cluster, watch::Receiver<Arc<str>>);

#[cfg(feature = "http")]
impl tonic::server::StreamingService<Cursor> for Subscription {
    type Response = Frame;
    type ResponseStream = tonic::codegen::BoxStream<Frame>;
    type Future = BoxFuture<tonic::Response<Self::ResponseStream>, tonic::Status>;

    fn call(&mut self, request: tonic::Request<Streaming<Cursor>>) -> Self::Future {
        use futures_util::StreamExt;
        use tonic::Status;
        let Self(db, mut credentials) = Self(self.0.clone(), self.1.clone());
        Box::pin(async move {
            let proof = db
                .stream_archive_proof()
                .await
                .map_err(|e| Status::unavailable(e.to_string()))?;
            let mut cursors = request.into_inner();
            let frames = async_stream::try_stream! {
                loop {
                    let Some(cursor) = timeout(STALL, cursors.message()).await
                        .map_err(|_| Status::deadline_exceeded("peer cursor timeout"))?? else { break; };
                    if cursor.marker.len() > MAX_CURSOR {
                        Err(Status::invalid_argument("oversized peer cursor"))?;
                    }
                    loop {
                        let transfer = db.subscribe(&cursor.marker).await.map_err(|(code, msg)| match code {
                            StatusCode::GONE => Status::out_of_range(msg),
                            StatusCode::CONFLICT => Status::failed_precondition(msg),
                            _ => Status::unavailable(msg),
                        })?;
                        let Some(mut data) = transfer else {
                            yield Frame { part: Some(Part::Idle(true)) };
                            continue;
                        };
                        while let Some(bytes) = data.next().await {
                            let mut bytes = bytes.map_err(|e| Status::unavailable(e.to_string()))?;
                            while !bytes.is_empty() {
                                let chunk = bytes.split_to(bytes.len().min(CHUNK));
                                yield Frame { part: Some(Part::Data(chunk)) };
                            }
                        }
                        yield Frame { part: Some(Part::End(true)) };
                        break;
                    }
                }
            };
            let frames = frames.take_until(async move {
                let _ = credentials.changed().await;
            });
            let mut reply = tonic::Response::new(Box::pin(frames) as Self::ResponseStream);
            reply
                .metadata_mut()
                .insert(ARCHIVE_PROOF, proof.parse().expect("hex archive proof"));
            Ok(reply)
        })
    }
}

fn payload(
    inbound: &mut Streaming<Frame>,
    bytes: Bytes,
) -> stream::BoxStream<'_, io::Result<Bytes>> {
    use futures_util::StreamExt;
    stream::try_unfold((inbound, Some(bytes)), |(inbound, first)| async move {
        let part = match first {
            Some(bytes) => Part::Data(bytes),
            None => next_frame(inbound).await?,
        };
        match part {
            Part::End(true) => Ok(None),
            Part::Data(bytes) if !bytes.is_empty() && bytes.len() <= CHUNK => {
                Ok(Some((bytes, (inbound, None))))
            }
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid transfer frame",
            )),
        }
    })
    .boxed()
}
