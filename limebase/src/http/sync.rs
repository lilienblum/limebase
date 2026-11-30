//! The page stream used by Turso Sync. Page IDs on the wire are zero-based.
use std::{ops::Range, time::Duration};

use axum::{
    Extension,
    body::{Body, Bytes},
    http::{StatusCode, header},
    response::{IntoResponse, Response},
};
use futures_util::{StreamExt, stream};
use prost::Message;
use roaring::RoaringBitmap;
use turso_sync_engine::server_proto::{
    PageData, PageSetRawEncodingProto, PageUpdatesEncodingReq, PullUpdatesProtocol,
    PullUpdatesReqProtoBody, PullUpdatesRespProtoBody, PullUpdatesStreamKind,
};

use super::{App, Failure};
use crate::{Database, Error, Receipt, sqlite_file::SyncSnapshot};

const PAGE_BYTES: usize = 4096;
const PAGES_PER_CHUNK: u32 = 32;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Revision {
    Empty,
    Commit(Receipt),
}

impl Revision {
    fn parse(value: &str) -> Result<Option<Self>, Failure> {
        if value.is_empty() {
            return Ok(None);
        }
        if value == "0" {
            return Ok(Some(Self::Empty));
        }
        let invalid = || (StatusCode::BAD_REQUEST, "invalid sync revision".into());
        let (number, id) = value.split_once(':').ok_or_else(invalid)?;
        let revision = number.parse::<u64>().map_err(|_| invalid())?;
        if revision == 0 {
            return Err(invalid());
        }
        let id = id.parse().map_err(|_| invalid())?;
        Ok(Some(Self::Commit(Receipt { revision, id })))
    }

    fn encode(receipt: Option<Receipt>) -> String {
        receipt.map_or_else(|| "0".to_owned(), |r| format!("{}:{}", r.revision, r.id))
    }

    fn receipt(self) -> Option<Receipt> {
        match self {
            Self::Empty => None,
            Self::Commit(receipt) => Some(receipt),
        }
    }
}

fn storage_failure(error: Error) -> Failure {
    match error {
        Error::Conflict(_) => (
            StatusCode::CONFLICT,
            "the requested sync revision is unavailable on this database".into(),
        ),
        _ => (
            StatusCode::SERVICE_UNAVAILABLE,
            "unable to read the sync snapshot".into(),
        ),
    }
}

fn supported_snapshot(
    snapshot: crate::Result<Option<SyncSnapshot>>,
) -> Result<SyncSnapshot, Failure> {
    snapshot.map_err(storage_failure)?.ok_or_else(|| {
        (
            StatusCode::UNPROCESSABLE_ENTITY,
            "Turso Sync requires a database with 4096-byte SQLite pages".into(),
        )
    })
}

async fn current_after_wait(
    db: &Database,
    previous: Revision,
    millis: u32,
) -> Result<Option<Receipt>, Failure> {
    // Subscribe before reading the head so a commit between checking and waiting is observed.
    let mut commits = db.subscribe_publications();
    let until = tokio::time::Instant::now() + Duration::from_millis(u64::from(millis.min(30_000)));
    loop {
        let head = db.committed_head().await.map_err(storage_failure)?;
        if head != previous.receipt() || tokio::time::Instant::now() >= until {
            return Ok(head);
        }
        let _ = tokio::time::timeout_at(until, commits.changed()).await;
    }
}

fn selector(request: &PullUpdatesReqProtoBody) -> Result<Option<RoaringBitmap>, Failure> {
    if request.encoding != PageUpdatesEncodingReq::Raw as i32
        || request.stream_kind != PullUpdatesStreamKind::Pages as i32
        || !request.server_query_selector.is_empty()
        || !request.client_pages.is_empty()
    {
        return Err((
            StatusCode::UNPROCESSABLE_ENTITY,
            "expected a raw page pull with an optional page bitmap".into(),
        ));
    }
    if request.server_pages_selector.is_empty() {
        return Ok(None);
    }
    let invalid = || (StatusCode::BAD_REQUEST, "invalid sync page bitmap".into());
    let mut bytes = request.server_pages_selector.as_ref();
    let pages = RoaringBitmap::deserialize_from(&mut bytes).map_err(|_| invalid())?;
    if !bytes.is_empty() {
        return Err(invalid());
    }
    Ok(Some(pages))
}

struct PageStream {
    snapshot: SyncSnapshot,
    // Only needed when an old checkpoint prevents resolving changes directly from the log.
    compare_to: Option<SyncSnapshot>,
    selected: Option<RoaringBitmap>,
    next: u32,
}

impl PageStream {
    fn next_range(&mut self) -> Option<Range<u32>> {
        let end = self.snapshot.page_count();
        if self.next >= end {
            return None;
        }
        let (first, end) = match &self.selected {
            Some(bitmap) => {
                let mut ids = bitmap.range(self.next..end);
                let first = ids.next()?;
                let mut end = first + 1;
                // A selector can cover billions of pages. Only inspect the current chunk.
                for id in ids.take(PAGES_PER_CHUNK as usize - 1) {
                    if id != end {
                        break;
                    }
                    end += 1;
                }
                (first, end)
            }
            None => (
                self.next,
                self.next.saturating_add(PAGES_PER_CHUNK).min(end),
            ),
        };
        self.next = end;
        Some(first..end)
    }

    async fn chunk(&mut self) -> crate::Result<Option<Bytes>> {
        while let Some(range) = self.next_range() {
            let first = range.start;
            let count = range.end - first;
            let pages = self.snapshot.pages(first + 1, count).await?;
            let old = match &self.compare_to {
                Some(base) if first < base.page_count() => {
                    base.pages(first + 1, count.min(base.page_count() - first))
                        .await?
                }
                _ => Bytes::new(),
            };
            let mut chunk = Vec::new();
            for (index, id) in range.enumerate() {
                let slice = index * PAGE_BYTES..(index + 1) * PAGE_BYTES;
                let page = pages.slice(slice.clone());
                if old.get(slice) == Some(page.as_ref()) {
                    continue;
                }
                PageData {
                    page_id: u64::from(id),
                    encoded_page: page,
                }
                .encode_length_delimited(&mut chunk)
                .expect("Vec has room for one page");
            }
            if !chunk.is_empty() {
                return Ok(Some(chunk.into()));
            }
        }
        Ok(None)
    }
}

pub(super) async fn pull(Extension(app): Extension<App>, body: Bytes) -> Result<Response, Failure> {
    let request = PullUpdatesReqProtoBody::decode(body).map_err(|_| {
        (
            StatusCode::BAD_REQUEST,
            "invalid pull-updates protobuf".into(),
        )
    })?;
    let mut selected = selector(&request)?;
    let client = Revision::parse(&request.client_revision)?;
    let server = Revision::parse(&request.server_revision)?;
    let db = &app.engine.db;

    let cached_size = *app.sync_size.lock().unwrap();
    if let Some(previous) = client
        && server.is_none()
        && (request.long_poll_timeout_ms > 0
            || cached_size.is_some_and(|(tip, _)| tip == previous.receipt()))
    {
        let head = current_after_wait(db, previous, request.long_poll_timeout_ms).await?;
        if head == previous.receipt()
            && let Some((cached, size)) = cached_size
            && cached == head
        {
            return Ok((
                [(header::CONTENT_TYPE, "application/protobuf")],
                header_frame(head, size),
            )
                .into_response());
        }
    }
    let snapshot = supported_snapshot(match server {
        Some(Revision::Empty) => SyncSnapshot::empty(db).await,
        _ => SyncSnapshot::open(db, server.and_then(Revision::receipt)).await,
    })?;
    let tip = snapshot.receipt();
    let mut compare_to = None;
    if let Some(client) = client {
        if client.receipt() == tip {
            selected = Some(RoaringBitmap::new());
        } else if let Revision::Commit(old) = client {
            if tip.is_none_or(|tip| old.revision >= tip.revision) {
                return Err(storage_failure(Error::Conflict(old.revision)));
            }
            match snapshot
                .changed_pages(db, old)
                .await
                .map_err(storage_failure)?
            {
                Some(pages) => {
                    let mut changed: RoaringBitmap = pages.into_iter().map(|id| id - 1).collect();
                    if let Some(selection) = selected {
                        changed &= selection;
                    }
                    selected = Some(changed);
                }
                None => {
                    compare_to = Some(supported_snapshot(SyncSnapshot::open(db, Some(old)).await)?);
                }
            }
        }
    }
    let size = snapshot.page_count();
    *app.sync_size.lock().unwrap() = Some((tip, size));
    let first = stream::once(async move { Ok::<_, Error>(header_frame(tip, size)) });
    let pages = stream::try_unfold(
        PageStream {
            snapshot,
            selected,
            compare_to,
            next: 0,
        },
        |mut state| async move { Ok(state.chunk().await?.map(|chunk| (chunk, state))) },
    );
    Ok((
        [(header::CONTENT_TYPE, "application/protobuf")],
        Body::from_stream(first.chain(pages)),
    )
        .into_response())
}

fn header_frame(tip: Option<Receipt>, size: u32) -> Bytes {
    PullUpdatesRespProtoBody {
        server_revision: Revision::encode(tip),
        db_size: u64::from(size),
        raw_encoding: Some(PageSetRawEncodingProto {}),
        protocol: PullUpdatesProtocol::Pages as i32,
        ..Default::default()
    }
    .encode_length_delimited_to_vec()
    .into()
}

#[cfg(test)]
mod tests;
