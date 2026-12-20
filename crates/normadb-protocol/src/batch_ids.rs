//! The batch IDs the server derives from idempotency keys. The server never
//! stores or returns a key, but the batch a keyed write commits under is a
//! pure function of the key, so a client that replays writes with stable
//! keys finds what a key wrote by reading `batch_id` (`include_batch_id`)
//! or filtering `GET /changes` by it.

use sha2::{Digest, Sha256};

fn canonical_ulid(key: &str) -> bool {
    ulid::Ulid::from_string(key).is_ok_and(|u| u.to_string() == key)
}

fn ulid_of(material: &[u8]) -> String {
    let digest = Sha256::digest(material);
    let mut bytes = [0u8; 16];
    for (b, d) in bytes.iter_mut().zip(digest.iter()) {
        *b = *d;
    }
    ulid::Ulid::from_bytes(bytes).to_string()
}

/// The `batch_id` of an interactive write (`POST /mutate`, `POST /reviews`)
/// that `principal` sends with idempotency key `key`: the key itself when it
/// is a canonical uppercase ULID, else the ULID of the first 16 bytes of
/// `SHA-256("normadb:idempotency:v1\n" + principal + "\n" + key)`. Two
/// principals sending one key commit under different batches.
#[must_use]
pub fn idempotency_batch_id(principal: &str, key: &str) -> String {
    if canonical_ulid(key) {
        return key.to_owned();
    }
    let mut material = Vec::with_capacity(24 + principal.len() + key.len());
    material.extend_from_slice(b"normadb:idempotency:v1\n");
    material.extend_from_slice(principal.as_bytes());
    material.push(b'\n');
    material.extend_from_slice(key.as_bytes());
    ulid_of(&material)
}

/// The `batch_id` of a `POST /sync` with `idempotency_key` `key`: the key
/// itself when it is a canonical uppercase ULID, else the ULID of the first
/// 16 bytes of `SHA-256("normadb-sync\0" + key)`. The principal is not part
/// of it.
#[must_use]
pub fn sync_batch_id(key: &str) -> String {
    if canonical_ulid(key) {
        return key.to_owned();
    }
    let mut material = Vec::with_capacity(13 + key.len());
    material.extend_from_slice(b"normadb-sync\0");
    material.extend_from_slice(key.as_bytes());
    ulid_of(&material)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(serde::Deserialize)]
    struct Vectors {
        idempotency: Vec<IdempotencyVector>,
        sync: Vec<SyncVector>,
    }

    #[derive(serde::Deserialize)]
    struct IdempotencyVector {
        principal: String,
        key: String,
        batch_id: String,
    }

    #[derive(serde::Deserialize)]
    struct SyncVector {
        key: String,
        batch_id: String,
    }

    #[test]
    fn derivations_match_the_shared_vectors() {
        let text = include_str!("../../../conformance/http-contract/batch-ids.json");
        let v: Vectors = serde_json::from_str(text).unwrap();
        assert!(!v.idempotency.is_empty() && !v.sync.is_empty());
        for c in &v.idempotency {
            assert_eq!(idempotency_batch_id(&c.principal, &c.key), c.batch_id);
        }
        for c in &v.sync {
            assert_eq!(sync_batch_id(&c.key), c.batch_id);
        }
    }
}
