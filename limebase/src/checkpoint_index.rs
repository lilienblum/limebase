//! A disposable local receipt for a checkpoint previously reached by this reader.

use hmac::{Hmac, Mac};
use object_store::{ObjectStore, path::Path};
#[cfg(not(target_arch = "wasm32"))]
use sha2::Digest;
use sha2::Sha256;

use crate::{Database, Receipt, Record};

pub(crate) struct CheckpointIndex {
    files: Box<dyn ObjectStore>,
    path: Path,
    signer: Hmac<Sha256>,
}

impl CheckpointIndex {
    #[cfg(not(target_arch = "wasm32"))]
    pub fn new(dir: &std::path::Path, db: &Database) -> Option<Self> {
        std::fs::create_dir_all(dir).ok()?;
        let files = object_store::local::LocalFileSystem::new_with_prefix(dir).ok()?;
        let prefix = db.prefix.as_ref().as_bytes();
        let name = format!("limebase-checkpoint-v1-{:x}", Sha256::digest(prefix));
        let mut signer = Hmac::new_from_slice(&db.key).expect("HMAC accepts a 32-byte key");
        // Bind the local hint to this key, database prefix and reader format.
        signer.update(b"limebase/local-checkpoint/formats-1-2/v1\0");
        signer.update(prefix);
        Some(Self {
            files: Box::new(files),
            path: Path::from(name),
            signer,
        })
    }

    // Fixed-size local file: big-endian revision, UUID, HMAC-SHA256.
    pub async fn checkpoint(&self, db: &Database) -> Option<Record> {
        let file = self.files.get(&self.path).await.ok()?;
        if file.meta.size != 56 {
            return None;
        }
        let bytes: [u8; 56] = file.bytes().await.ok()?.as_ref().try_into().ok()?;
        let mut mac = self.signer.clone();
        mac.update(&bytes[..24]);
        mac.verify_slice(&bytes[24..]).ok()?;
        let revision = u64::from_be_bytes(bytes[..8].try_into().ok()?);
        let record = db.record(revision).await.ok().flatten()?;
        (record.receipt.id.as_bytes() == &bytes[8..24] && record.is_checkpoint()).then_some(record)
    }

    pub async fn save(&self, receipt: Receipt) {
        let mut bytes = Vec::with_capacity(56);
        bytes.extend_from_slice(&receipt.revision.to_be_bytes());
        bytes.extend_from_slice(receipt.id.as_bytes());
        let mut mac = self.signer.clone();
        mac.update(&bytes);
        bytes.extend_from_slice(&mac.finalize().into_bytes());
        // LocalFileSystem replaces the file atomically. A lost or older hint
        // only increases the number of records read on restart.
        let _ = self.files.put(&self.path, bytes.into()).await;
    }
}
