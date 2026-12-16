use bytes::Bytes;
use normadb_types::Sha256;

use super::ring::ClockRing;
use super::verified::verify_hash;
use super::{assemble, block_count, block_range, covering_blocks, BLOCK_SIZE};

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
    let mut keys: Vec<char> = r.keys().copied().collect();
    keys.sort_unstable();
    assert_eq!(keys, vec!['d', 'e', 'f']);
    for k in ['d', 'e', 'f'] {
        r.get(&k);
    }
    let ev = r.insert('g', 7).unwrap();
    assert!(['d', 'e', 'f'].contains(&ev.0));
    assert_eq!(r.len(), 3);
    let mut z: ClockRing<u8, u8> = ClockRing::new(0);
    assert_eq!(z.insert(1, 1), Some((1, 1)));
    assert!(z.is_empty());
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
