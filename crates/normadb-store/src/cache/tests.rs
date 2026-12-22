use std::collections::BTreeSet;
use std::sync::Arc;

use bytes::Bytes;
use normadb_types::Sha256;

use crate::manifest::FileRef;

use super::aged::AgedIndex;
use super::ring::ClockRing;
use super::verified::{verify_hash, StreamedFile, VerifiedBytes};
use super::{assemble, block_count, block_range, covering_blocks, FileKey, BLOCK_SIZE};

#[test]
fn clock_eviction_order() {
    let mut r: ClockRing<char, u32> = ClockRing::new(3);
    assert!(r.insert('a', 1).is_none());
    assert!(r.insert('b', 2).is_none());
    assert!(r.insert('c', 3).is_none());
    assert_eq!(r.get(&'a'), Some(&1));
    assert_eq!(r.insert('d', 4), Some(('b', 2)));
    assert_eq!(r.insert('e', 5), Some(('c', 3)));
    assert_eq!(r.insert('f', 6), Some(('a', 1)));
    assert_eq!(r.len(), 3);
    for k in ['d', 'e', 'f'] {
        assert!(r.get(&k).is_some());
    }
    let ev = r.insert('g', 7).unwrap();
    assert!(['d', 'e', 'f'].contains(&ev.0));
    assert_eq!(r.len(), 3);
    let mut z: ClockRing<u8, u8> = ClockRing::new(0);
    assert_eq!(z.insert(1, 1), Some((1, 1)));
    assert_eq!(z.len(), 0);
}

#[test]
fn blocks_and_assembly() {
    assert_eq!(block_count(0), 0);
    assert_eq!(block_count(1), 1);
    assert_eq!(block_count(BLOCK_SIZE), 1);
    assert_eq!(block_count(BLOCK_SIZE + 1), 2);
    assert_eq!(block_range(1, BLOCK_SIZE + 10), BLOCK_SIZE..BLOCK_SIZE + 10);
    assert_eq!(covering_blocks(&(0..1)), 0..1);
    assert_eq!(covering_blocks(&(BLOCK_SIZE - 1..BLOCK_SIZE + 1)), 0..2);
    let b0 = Bytes::from(vec![0u8; usize::try_from(BLOCK_SIZE).unwrap()]);
    let b1 = Bytes::from(vec![1u8; 10]);
    let out = assemble(&(BLOCK_SIZE - 2..BLOCK_SIZE + 3), &[(0, b0), (1, b1)]).unwrap();
    assert_eq!(&out[..], &[0, 0, 1, 1, 1]);
}

#[test]
fn verified_bytes_require_matching_hash() {
    let data = Bytes::from_static(b"abc");
    let expected = Sha256::digest(&data);
    let ok = verify_hash("k", 3, &expected, data.clone()).unwrap();
    assert_eq!(ok.as_bytes(), b"abc");
    assert_eq!(ok.into_bytes(), data);
    assert!(verify_hash("k", 3, &Sha256::digest(b"other"), data.clone()).is_err());
    assert!(verify_hash("k", 4, &expected, data).is_err());
}

#[test]
fn verified_blocks_cover_the_bytes_and_carry_their_own_digests() {
    let data = Bytes::from_static(b"abcdef");
    let v = verify_hash("k", 6, &Sha256::digest(&data), data.clone()).unwrap();
    assert_eq!(v.digest(), Sha256::digest(&data));
    for (block_len, want) in [
        (4, vec!["abcd", "ef"]),
        (3, vec!["abc", "def"]),
        (6, vec!["abcdef"]),
        (7, vec!["abcdef"]),
    ] {
        let blocks = v.blocks(block_len);
        let got: Vec<&[u8]> = blocks.iter().map(VerifiedBytes::as_bytes).collect();
        assert_eq!(got, want.iter().map(|w| w.as_bytes()).collect::<Vec<_>>());
        for b in &blocks {
            assert_eq!(b.digest(), Sha256::digest(b.as_bytes()));
        }
    }
}

fn file_ref(path: &str, data: &[u8]) -> FileRef {
    FileRef {
        path: path.into(),
        size: u64::try_from(data.len()).unwrap(),
        sha256: Sha256::digest(data),
    }
}

#[test]
fn streamed_file_hashes_each_block_and_checks_the_whole() {
    let data: Vec<u8> = (0..23u8).collect();
    let file = file_ref("f", &data);
    for chunk in [1usize, 3, 4, 5, 23] {
        let mut s = StreamedFile::new(4, [0u64, 2, 5].into_iter().collect(), 6);
        for c in data.chunks(chunk) {
            s.push(Bytes::copy_from_slice(c));
        }
        assert_eq!(s.total(), 23);
        let (digests, kept) = s.finish(&file).unwrap();
        let expected: Vec<Sha256> = data.chunks(4).map(Sha256::digest).collect();
        assert_eq!(digests, expected);
        let got: Vec<(u64, Vec<u8>, Sha256)> = kept
            .iter()
            .map(|(b, v)| (*b, v.as_bytes().to_vec(), v.digest()))
            .collect();
        assert_eq!(
            got,
            vec![
                (0, data[0..4].to_vec(), expected[0]),
                (2, data[8..12].to_vec(), expected[2]),
                (5, data[20..23].to_vec(), expected[5]),
            ]
        );
    }
    let mut bad = StreamedFile::new(4, [0u64].into_iter().collect(), 6);
    let mut tampered = data.clone();
    tampered[9] ^= 1;
    bad.push(Bytes::from(tampered));
    assert!(bad.finish(&file).is_err());
    let mut short = StreamedFile::new(4, BTreeSet::new(), 6);
    short.push(Bytes::copy_from_slice(&data[..22]));
    assert!(short.finish(&file).is_err());
}

fn key(n: u8) -> FileKey {
    FileKey {
        path: format!("f{n}"),
        sha256: Sha256::digest(&[n]),
    }
}

fn digests(n: usize) -> Arc<[Sha256]> {
    (0..n).map(|i| Sha256::digest(&i.to_le_bytes())).collect()
}

#[test]
fn digest_index_is_bounded_and_evicts_oldest_first() {
    let mut idx: AgedIndex<Arc<[Sha256]>> = AgedIndex::new(10);
    idx.insert(key(1), digests(4));
    idx.insert(key(2), digests(4));
    assert_eq!(idx.held(), 8);
    idx.insert(key(3), digests(4));
    assert!(idx.get(&key(1)).is_none());
    assert_eq!(idx.get(&key(2)).unwrap(), digests(4));
    assert_eq!(idx.get(&key(3)).unwrap(), digests(4));
    assert_eq!(idx.held(), 8);
    idx.insert(key(2), digests(2));
    assert_eq!(idx.held(), 6);
    idx.insert(key(4), digests(5));
    assert!(idx.get(&key(3)).is_none());
    assert_eq!(idx.get(&key(2)).unwrap(), digests(2));
    assert_eq!(idx.held(), 7);
    idx.insert(key(5), digests(11));
    assert!(idx.get(&key(5)).is_none());
    assert_eq!(idx.held(), 7);
    idx.clear();
    assert_eq!(idx.held(), 0);
    assert!(idx.get(&key(4)).is_none());
}
