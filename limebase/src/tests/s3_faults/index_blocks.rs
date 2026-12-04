use super::*;
use object_store::ObjectStoreExt;
use std::collections::BTreeSet;

#[derive(Debug, Default)]
pub(super) struct Reads {
    image_offsets: Vec<u64>,
    blocks: Vec<(String, u64, u64)>,
}

impl Reads {
    pub(super) fn observe(&mut self, request: &HttpRequest) {
        if request.method() != "GET" {
            return;
        }
        let path = request.uri().path();
        let index = path.rsplit_once("/index-blocks/");
        if index.is_none() && !path.contains("/images/") {
            return;
        }
        let (start, end) = request
            .headers()
            .get("range")
            .expect("a cold point lookup must use S3 Range GETs for the image and index")
            .to_str()
            .unwrap()
            .strip_prefix("bytes=")
            .unwrap()
            .split_once('-')
            .unwrap();
        let start: u64 = start.parse().unwrap();
        let end: u64 = end.parse().unwrap();
        assert!(end >= start);
        if let Some((_, key)) = index {
            self.blocks.push((key.to_owned(), start, end + 1));
        } else {
            assert!(end - start < crate::patch::CHECKPOINT_RANGE);
            self.image_offsets.push(start);
        }
    }
}

async fn indexed_read(db: &Database, id: i64) -> Result<i64> {
    let tx = db.begin().await?;
    let mut rows = tx
        .query(
            "SELECT id FROM catalog WHERE id=? AND length(body)=8192",
            [id],
        )
        .await?;
    Ok(rows.next().await?.unwrap().get(0)?)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "writes to the configured S3-compatible test bucket"]
async fn s3_cold_indexed_read_fetches_only_its_checkpoint_index_blocks() -> Result<()> {
    // Only the cold SQL process uses the metered transport. The writer, test
    // inspections and scoped cleanup do not contribute to the access count.
    let store = Arc::new(s3_test_builder().build()?);
    for rows in [64, 4096] {
        let prefix = s3_test_prefix();
        let writer = Database::new(store.clone(), prefix.clone(), KEY).with_paged_checkpoints();
        let tx = writer.begin().await?;
        tx.execute(
            "CREATE TABLE catalog(id INTEGER PRIMARY KEY, body BLOB)",
            (),
        )
        .await?;
        tx.execute(
            "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<?)
             INSERT INTO catalog SELECT i, zeroblob(8192) FROM n",
            [rows],
        )
        .await?;
        let receipt = tx.commit().await?;
        let record = writer.record(receipt.revision).await?.unwrap();
        let index = record.ranges.unwrap();
        let block_count = index.blocks.len() / 32;
        let key = receipt.id.to_string();
        let object = prefix.clone().join("index-blocks").join(key.as_str());
        if rows == 64 {
            assert_eq!(block_count, 0);
            assert!(!index.hashes.is_empty());
            assert!(matches!(
                store.head(&object).await,
                Err(object_store::Error::NotFound { .. })
            ));
        } else {
            assert!(block_count >= 4);
            assert!(index.hashes.is_empty());
        }

        let trace = Arc::new(Mutex::new(Reads::default()));
        let metered = Arc::new(
            s3_test_builder()
                .with_http_connector(Faults {
                    checkpoint_reads: Some(trace.clone()),
                    ..Default::default()
                })
                .build()?,
        );
        let open = || Database::new(metered.clone(), prefix.clone(), KEY).with_paged_checkpoints();
        let reader = open();
        assert_eq!(indexed_read(&reader, rows).await?, rows);
        let reads = std::mem::take(&mut *trace.lock().unwrap());
        assert!(!reads.image_offsets.is_empty());
        if block_count == 0 {
            assert!(reads.blocks.is_empty());
            continue;
        }

        // Each full Protobuf leaf is one bytes field (tag, two-byte length,
        // and 128 SHA-256s). Use the image ranges that SQL actually read as
        // the oracle so changes to Turso's B-tree layout keep working.
        let object_size = store.head(&object).await?.size;
        const LEAF_BYTES: u64 = 1 + 2 + 128 * 32;
        let required: BTreeSet<_> = reads
            .image_offsets
            .iter()
            .map(|offset| {
                let block = offset / crate::patch::CHECKPOINT_RANGE / 128;
                (
                    key.clone(),
                    block * LEAF_BYTES,
                    ((block + 1) * LEAF_BYTES).min(object_size),
                )
            })
            .collect();
        assert!(required.len() < block_count);
        assert_eq!(reads.blocks.len(), required.len(), "duplicate leaf GET");
        assert_eq!(reads.blocks.into_iter().collect::<BTreeSet<_>>(), required);
        eprintln!(
            "cold primary-key lookup: {} image ranges, {}/{} index blocks, {}/{} index bytes",
            reads.image_offsets.len(),
            required.len(),
            block_count,
            required
                .iter()
                .map(|(_, start, end)| end - start)
                .sum::<u64>(),
            object_size
        );
        assert_eq!(indexed_read(&reader, rows).await?, rows);
        assert!(
            trace.lock().unwrap().blocks.is_empty(),
            "warm read refetched an index block"
        );

        // Verify independently authenticated leaves on a new reader. Corruption
        // outside the lookup has no effect. Corruption inside fails the query.
        let original = store.get(&object).await?.bytes().await?;
        let mut damaged = original.to_vec();
        let unused = (0..block_count as u64)
            .map(|block| block * LEAF_BYTES)
            .find(|start| !required.iter().any(|read| read.1 == *start))
            .unwrap();
        damaged[unused as usize + 3] ^= 1;
        store.put(&object, damaged.clone().into()).await?;
        assert_eq!(indexed_read(&open(), rows).await?, rows);
        damaged[required.first().unwrap().1 as usize + 3] ^= 1;
        store.put(&object, damaged.into()).await?;
        let retry = open();
        assert!(indexed_read(&retry, rows).await.is_err());
        store.put(&object, original.into()).await?;
        assert_eq!(indexed_read(&retry, rows).await?, rows);
    }
    Ok(())
}
