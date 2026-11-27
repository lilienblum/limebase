mod protobuf;
pub(crate) use protobuf::ProtoReceipt;

use super::{Payload, RangeMap, Record};
use crate::{Error, Receipt, Result};
use base64::prelude::{BASE64_STANDARD, Engine as _};
use bytes::Bytes;
use serde::{Deserialize, Deserializer, de};

impl Record {
    pub fn encode(&self) -> Result<Vec<u8>> {
        protobuf::encode(self)
    }

    pub fn decode(bytes: &[u8], revision: u64) -> Result<Self> {
        // Canonical writers emit tag 1 first. Other protobuf encoders may put an
        // unknown field first, including a byte that resembles a historical slot.
        let record = match protobuf::decode(bytes) {
            Ok(record) => record,
            Err(_) if matches!(bytes.first(), Some(0x80..=0x8f | 0xde | 0xdf)) => {
                let mut remaining = bytes;
                let record = Self::deserialize(&mut rmp_serde::Deserializer::new(&mut remaining))
                    .map_err(|err| Error::Invalid(format!("commit {revision}: {err}")))?;
                if !remaining.is_empty() {
                    return Err(Error::Invalid(format!(
                        "trailing bytes in commit {revision}"
                    )));
                }
                record
            }
            Err(_) if bytes.iter().find(|b| !b.is_ascii_whitespace()) == Some(&b'{') => {
                Self::decode_json(bytes, revision)?
            }
            Err(err) => return Err(err),
        };
        if record.receipt.revision != revision || revision == 0 {
            return Err(Error::Invalid(format!("unexpected record at {revision}")));
        }
        let payload_valid = match record.format {
            1 => record.payload.is_none() && record.epoch.is_none(),
            2 | 3 => {
                matches!(
                    record.payload,
                    Some(Payload::Checkpoint | Payload::Wal { .. })
                ) && (record.format == 3) == record.epoch.is_some()
            }
            4 => record.is_patch() && record.ranges.is_none(),
            version => {
                return Err(Error::Invalid(format!(
                    "unsupported format {version} at revision {revision}"
                )));
            }
        };
        if !payload_valid {
            return Err(Error::Invalid(format!(
                "invalid commit payload at revision {revision}"
            )));
        }
        if let Some(epoch) = record.epoch {
            let valid = epoch.revision > 0
                && (epoch.revision < revision
                    || (epoch == record.receipt && (record.is_checkpoint() || record.is_patch())));
            if !valid {
                return Err(Error::Invalid(format!(
                    "invalid writer epoch at revision {revision}"
                )));
            }
        }
        if let Some(cluster) = record.cluster_epoch
            && (record.epoch != Some(record.receipt)
                || cluster.revision == 0
                || cluster.id.is_nil())
        {
            return Err(Error::Invalid(format!(
                "invalid cluster grant at revision {revision}"
            )));
        }
        Ok(record)
    }

    fn decode_json(bytes: &[u8], revision: u64) -> Result<Self> {
        // Older readers ignored additive fields unrelated to their format, even
        // when those fields had a type unknown to that version.
        #[derive(Deserialize)]
        struct Legacy {
            cluster_epoch: Option<Receipt>,
            ranges_v1: Option<RangeMap>,
            format: u8,
            epoch: Option<serde_json::Value>,
            receipt: Receipt,
            sha256: String,
            payload: Option<serde_json::Value>,
        }
        let invalid = |err| Error::Invalid(format!("commit {revision}: {err}"));
        let wire: Legacy = serde_json::from_slice(bytes).map_err(invalid)?;
        let payload = if (2..=4).contains(&wire.format) {
            Some(serde_json::from_value(wire.payload.unwrap_or_default()).map_err(invalid)?)
        } else {
            None
        };
        let epoch = if wire.format == 3 || (wire.format == 4 && wire.epoch.is_some()) {
            Some(serde_json::from_value(wire.epoch.unwrap_or_default()).map_err(invalid)?)
        } else {
            None
        };
        let mut sha256 = [0; 32];
        let valid = if wire.format == 1 || wire.sha256.len() == 64 {
            hex::decode_to_slice(wire.sha256, &mut sha256).is_ok()
        } else {
            BASE64_STANDARD.decode_slice(wire.sha256, &mut sha256) == Ok(32)
        };
        if !valid {
            return Err(Error::Invalid(format!(
                "invalid SHA-256 at revision {revision}"
            )));
        }
        Ok(Self {
            format: wire.format,
            receipt: wire.receipt,
            epoch,
            cluster_epoch: wire.cluster_epoch,
            payload,
            sha256,
            ranges: wire.ranges_v1,
        })
    }
}

// Internally tagged Serde payloads buffer fields before decoding them. Match
// the actual wire type so binary hashes survive that step without transcoding.
pub(crate) fn range_bytes<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Bytes, D::Error> {
    struct RangeBytes;

    impl de::Visitor<'_> for RangeBytes {
        type Value = Bytes;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("binary bytes or legacy padded Base64")
        }

        fn visit_bytes<E: de::Error>(self, bytes: &[u8]) -> std::result::Result<Bytes, E> {
            Ok(Bytes::copy_from_slice(bytes))
        }

        fn visit_byte_buf<E: de::Error>(self, bytes: Vec<u8>) -> std::result::Result<Bytes, E> {
            Ok(bytes.into())
        }

        fn visit_str<E: de::Error>(self, text: &str) -> std::result::Result<Bytes, E> {
            BASE64_STANDARD
                .decode(text)
                .map(Bytes::from)
                .map_err(E::custom)
        }
    }
    deserializer.deserialize_any(RangeBytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frozen_wal_slot_decodes_identically_in_all_encodings() -> Result<()> {
        let legacy =
            include_bytes!("../../tests/fixtures/format-2/notes/commits/00000000000000000002");
        // Encoded independently by @msgpack/msgpack using the same legacy WAL.
        let packed =
            include_bytes!("../../tests/fixtures/msgpack/notes/commits/00000000000000000002");
        let record = Record::decode(legacy, 2)?;
        assert!(Record::decode(packed, 2)? == record);
        let emitted = record.encode()?;
        // protoc encoded these bytes from the public schema and the same fields.
        let protobuf =
            include_bytes!("../../tests/fixtures/protobuf/notes/commits/00000000000000000002");
        assert!(Record::decode(protobuf, 2)? == record);
        assert_eq!(emitted, protobuf.as_slice());
        // An additive field arriving before format must not look like an empty
        // MessagePack map, whose first byte also happens to be 0x80.
        assert!(Record::decode(&[&[0x80, 0x01, 0x00], emitted.as_slice()].concat(), 2)? == record);
        assert!(Record::decode(&emitted, 2)? == record);
        assert!(Record::decode(&emitted, 1).is_err());
        assert!(Record::decode(&emitted[..emitted.len() - 1], 2).is_err());
        assert!(Record::decode(&[emitted.as_slice(), &[0xc0]].concat(), 2).is_err());
        let mut future = record;
        future.format = 99;
        assert!(Record::decode(&future.encode()?, 2).is_err());
        Ok(())
    }

    #[test]
    fn legacy_range_maps_and_patch_hashes_survive_binary_reencoding() -> Result<()> {
        let mut slot = serde_json::json!({
            "format": 3,
            "receipt": {"id": "0dab19b5-1b06-4217-8603-964d051359c7", "revision": 1},
            "epoch": {"id": "0dab19b5-1b06-4217-8603-964d051359c7", "revision": 1},
            "sha256": BASE64_STANDARD.encode([5; 32]),
            "ranges_v1": {"len": 65536, "hashes": BASE64_STANDARD.encode([6; 32]), "mac": BASE64_STANDARD.encode([7; 32])},
            "payload": {"kind": "checkpoint"}
        });
        let checkpoint = Record::decode(slot.to_string().as_bytes(), 1)?;
        assert!(Record::decode(&checkpoint.encode()?, 1)? == checkpoint);
        assert_eq!(&checkpoint.ranges.unwrap().hashes[..], &[6; 32]);
        slot["format"] = 4.into();
        slot["receipt"] =
            serde_json::json!({"id": "ff0f960c-334c-472d-8572-7121b9af4716", "revision": 2});
        let ranges = slot.as_object_mut().unwrap().remove("ranges_v1").unwrap();
        slot["payload"] = serde_json::json!({
            "kind":"patch", "parent": slot["epoch"], "len":65536, "preserved":65536, "indices":[0],
            "hashes":ranges["hashes"], "mac":ranges["mac"]
        });
        let patch = Record::decode(slot.to_string().as_bytes(), 2)?;
        assert!(Record::decode(&patch.encode()?, 2)? == patch);
        let Some(Payload::Patch(patch)) = patch.payload else {
            panic!("expected patch")
        };
        assert_eq!(&patch.mac[..], &[7; 32]);
        Ok(())
    }
}
