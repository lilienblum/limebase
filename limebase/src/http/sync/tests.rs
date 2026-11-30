use std::{collections::BTreeMap, sync::Arc};

use axum::body::to_bytes;
use object_store::{memory::InMemory, path::Path};
use uuid::Uuid;

use super::*;
use crate::http::Server;

fn database() -> Database {
    Database::new(Arc::new(InMemory::new()), Path::from("sync"), [29; 32]).with_paged_checkpoints()
}

async fn fetch(app: &App, request: PullUpdatesReqProtoBody) -> Result<Response, Failure> {
    pull(Extension(app.clone()), request.encode_to_vec().into()).await
}

async fn decode(response: Response) -> (PullUpdatesRespProtoBody, BTreeMap<u64, Bytes>) {
    let mut bytes = to_bytes(response.into_body(), 2 << 20).await.unwrap();
    let header = PullUpdatesRespProtoBody::decode_length_delimited(&mut bytes).unwrap();
    assert_eq!(header.protocol, PullUpdatesProtocol::Pages as i32);
    assert!(header.raw_encoding.is_some());
    let mut pages = BTreeMap::new();
    while !bytes.is_empty() {
        let page = PageData::decode_length_delimited(&mut bytes).unwrap();
        assert_eq!(page.encoded_page.len(), PAGE_BYTES);
        assert!(page.page_id < header.db_size);
        assert!(pages.insert(page.page_id, page.encoded_page).is_none());
    }
    (header, pages)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn chunked_and_incremental_pulls_stay_on_the_requested_snapshot() {
    let db = database();
    let app = Server::new(db.clone(), String::new());
    db.execute("CREATE TABLE item(id INTEGER PRIMARY KEY,value,blob)", ())
        .await
        .unwrap();
    db.execute("INSERT INTO item VALUES (1,'old',zeroblob(250000))", ())
        .await
        .unwrap();
    let response = fetch(&app, Default::default()).await.unwrap();
    db.execute("UPDATE item SET value='new' WHERE id=1", ())
        .await
        .unwrap();
    let (old, mut base) = decode(response).await;
    assert!(old.db_size > u64::from(PAGES_PER_CHUNK));
    assert_eq!(base.len() as u64, old.db_size);

    let selected = RoaringBitmap::from_iter([0, 3, 4, old.db_size as u32 - 1, u32::MAX]);
    let mut bytes = Vec::new();
    selected.serialize_into(&mut bytes).unwrap();
    let (pin, subset) = decode(
        fetch(
            &app,
            PullUpdatesReqProtoBody {
                server_revision: old.server_revision.clone(),
                server_pages_selector: bytes.into(),
                ..Default::default()
            },
        )
        .await
        .unwrap(),
    )
    .await;
    assert_eq!(pin.server_revision, old.server_revision);
    assert_eq!(subset.len(), 4);
    for (id, data) in subset {
        assert_eq!(base[&id], data);
    }

    let (new, expected) = decode(fetch(&app, Default::default()).await.unwrap()).await;
    let (delta, changes) = decode(
        fetch(
            &app,
            PullUpdatesReqProtoBody {
                client_revision: old.server_revision.clone(),
                ..Default::default()
            },
        )
        .await
        .unwrap(),
    )
    .await;
    assert_eq!(delta.server_revision, new.server_revision);
    assert!(!changes.is_empty());
    base.extend(changes);
    base.retain(|id, _| *id < new.db_size);
    assert_eq!(base, expected);
    let (_, unchanged) = decode(
        fetch(
            &app,
            PullUpdatesReqProtoBody {
                client_revision: new.server_revision,
                ..Default::default()
            },
        )
        .await
        .unwrap(),
    )
    .await;
    assert!(unchanged.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unknown_receipts_and_unsupported_selectors_fail_before_the_page_stream() {
    let db = database();
    let app = Server::new(db.clone(), String::new());
    let actual = db
        .execute("CREATE TABLE item(id INTEGER PRIMARY KEY)", ())
        .await
        .unwrap();
    let foreign = Revision::encode(Some(Receipt {
        id: Uuid::new_v4(),
        ..actual
    }));
    for (request, status) in [
        (
            PullUpdatesReqProtoBody {
                client_revision: foreign.clone(),
                ..Default::default()
            },
            StatusCode::CONFLICT,
        ),
        (
            PullUpdatesReqProtoBody {
                server_revision: foreign,
                ..Default::default()
            },
            StatusCode::CONFLICT,
        ),
        (
            PullUpdatesReqProtoBody {
                server_query_selector: "SELECT * FROM item".into(),
                ..Default::default()
            },
            StatusCode::UNPROCESSABLE_ENTITY,
        ),
        (
            PullUpdatesReqProtoBody {
                server_pages_selector: Bytes::from_static(b"garbage"),
                ..Default::default()
            },
            StatusCode::BAD_REQUEST,
        ),
        (
            PullUpdatesReqProtoBody {
                stream_kind: PullUpdatesStreamKind::MvccLogicalLog as i32,
                ..Default::default()
            },
            StatusCode::UNPROCESSABLE_ENTITY,
        ),
    ] {
        assert_eq!(fetch(&app, request).await.unwrap_err().0, status);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unchanged_long_poll_waits_for_a_commit_or_its_deadline() {
    let db = database();
    let app = Server::new(db.clone(), String::new());
    let first = db.execute("CREATE TABLE events(n)", ()).await.unwrap();
    let (header, _) = decode(fetch(&app, Default::default()).await.unwrap()).await;
    assert_eq!(header.server_revision, Revision::encode(Some(first)));
    let request = |millis| PullUpdatesReqProtoBody {
        client_revision: Revision::encode(Some(first)),
        long_poll_timeout_ms: millis,
        ..Default::default()
    };
    let started = tokio::time::Instant::now();
    let (_, unchanged) = decode(fetch(&app, request(10)).await.unwrap()).await;
    assert!(started.elapsed() >= Duration::from_millis(10));
    assert!(unchanged.is_empty());
    let wait = fetch(&app, request(5000));
    tokio::pin!(wait);
    tokio::select! {
        _ = &mut wait => panic!("pull completed without a new commit"),
        _ = tokio::time::sleep(Duration::from_millis(5)) => {}
    }
    let last = db
        .execute("INSERT INTO events VALUES(1)", ())
        .await
        .unwrap();
    let (header, bytes) = decode(
        tokio::time::timeout(Duration::from_secs(2), wait)
            .await
            .unwrap()
            .unwrap(),
    )
    .await;
    assert_eq!(header.server_revision, Revision::encode(Some(last)));
    assert!(!bytes.is_empty());
}
