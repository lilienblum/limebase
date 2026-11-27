//! Reader for the fixed-width LBRANGE1 recovery caches from older releases.
use super::*;

const HEADER: usize = 72;
const EXTENT: usize = 80;
fn number(bytes: &[u8]) -> u64 {
    u64::from_be_bytes(bytes[..8].try_into().expect("validated field"))
}
fn receipt(bytes: &[u8]) -> Receipt {
    Receipt {
        revision: number(bytes),
        id: uuid::Uuid::from_bytes(bytes[8..24].try_into().expect("validated UUID")),
    }
}
pub(super) fn decode(bytes: &[u8], db: &Database) -> Result<RecoveryIndex> {
    if bytes.len() < HEADER + 32 || !(bytes.len() - HEADER - 32).is_multiple_of(EXTENT) {
        return Err(invalid());
    }
    let (body, tag) = bytes.split_at(bytes.len() - 32);
    mac(db, b"limebase/range-recovery-index/v1\0", body)
        .verify_slice(tag)
        .map_err(|_| invalid())?;
    let bounds = Bounds {
        checkpoint: receipt(&body[8..32]),
        tip: receipt(&body[32..56]),
        len: number(&body[64..]),
    };
    let mut overlay = Overlay::new(bounds.len);
    overlay.preserved = number(&body[56..]);
    for value in body[HEADER..].chunks_exact(EXTENT) {
        let index = number(value);
        let extent = Extent {
            receipt: receipt(&value[8..32]),
            offset: number(&value[32..]),
            visible: number(&value[40..]),
            hash: value[48..80].try_into().expect("fixed-size extent"),
        };
        bounds.check(index, &extent)?;
        if overlay.patched.insert(index, extent).is_some() {
            return Err(invalid());
        }
    }
    RecoveryIndex::new(bounds, overlay)
}
