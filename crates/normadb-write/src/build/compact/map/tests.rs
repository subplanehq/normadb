use std::collections::BTreeSet;

use normadb_types::{SegmentId, VersionId};

use super::*;

fn vid(n: u64) -> VersionId {
    VersionId::new(n).unwrap()
}

fn check<K, V>(map: &CompactMap<K, V>, want: &BTreeMap<K, V>)
where
    K: KeyCodec + Probe + fmt::Debug,
    V: Codec + Clone + PartialEq + fmt::Debug,
{
    let got: Vec<(K, V)> = map
        .iter()
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .collect();
    let exp: Vec<(K, V)> = want.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
    assert_eq!(got, exp);
    for (k, v) in want {
        assert_eq!(map.get(k).as_deref(), Some(v));
    }
}

#[test]
fn dense_maps_follow_a_btreemap_across_folds() {
    let mut map: CompactMap<VersionId, BTreeSet<VersionId>> = CompactMap::default();
    let mut want: BTreeMap<VersionId, BTreeSet<VersionId>> = BTreeMap::new();
    let mut x = 7u64;
    for round in 0..40u64 {
        for _ in 0..500 {
            x = x.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            let id = vid(1 + (x >> 33) % 200_000);
            if x.is_multiple_of(7) {
                assert_eq!(map.remove(&id), want.remove(&id));
            } else {
                map.get_or_default(id).insert(vid(round + 1));
                want.entry(id).or_default().insert(vid(round + 1));
            }
        }
        let shared = map.clone();
        map.fold();
        assert_eq!(map.delta_len(), 0);
        check(&map, &want);
        assert_eq!(shared, map);
    }
}

#[test]
fn delta_overlay_seals_and_folds_like_a_btreemap() {
    let mut map: CompactMap<VersionId, BTreeSet<VersionId>> = CompactMap::default();
    let initial: BTreeMap<VersionId, BTreeSet<VersionId>> =
        BTreeMap::from([(vid(1), BTreeSet::from([vid(10)]))]);
    map.insert(vid(1), initial[&vid(1)].clone());
    map.fold();
    assert_eq!(map.delta_len(), 0);
    let anchor = map.clone();
    let mut cur = map;
    let mut want = initial.clone();
    let mut x = 7u64;
    for round in 0..150u64 {
        let mut next = cur.clone();
        x = x.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
        let id = vid(1 + (x >> 33) % 500);
        if round % 9 == 8 {
            assert_eq!(next.remove(&id), want.remove(&id));
        } else {
            let v = vid(10_000 + round);
            next.get_or_default(id).insert(v);
            want.entry(id).or_default().insert(v);
        }
        next.seal_delta();
        cur = next;
        check(&cur, &want);
        check(&anchor, &initial);
    }
    cur.fold();
    assert_eq!(cur.delta_len(), 0);
    check(&cur, &want);
}

#[test]
fn patch_counts_match_pending_entries_across_folds() {
    let mut map: CompactMap<VersionId, BTreeSet<VersionId>> = CompactMap::default();
    let mut want = BTreeMap::new();
    for round in 1..=80u64 {
        for j in 0..20u64 {
            let id = vid(1 + (round * 17 + j * 13) % 300);
            if (round + j) % 7 == 0 {
                assert_eq!(map.remove(&id), want.remove(&id));
            } else {
                let v = vid(20_000 + round * 20 + j);
                map.get_or_default(id).insert(v);
                want.entry(id).or_default().insert(v);
            }
        }
        map.fold();
        let counted: usize = map
            .patch
            .counts
            .values()
            .map(|n| usize::try_from(*n).unwrap_or(usize::MAX))
            .sum();
        assert_eq!(counted, map.patch.map.len());
        for &chunk in map.patch.counts.keys() {
            let actual = map.patch.map.range(map.base.chunk_bounds(chunk)).count();
            assert_eq!(
                actual,
                usize::try_from(map.patch.counts[&chunk]).unwrap_or(usize::MAX)
            );
        }
        check(&map, &want);
    }
}

#[test]
fn sorted_maps_split_runs_and_survive_removals() {
    let mut map: CompactMap<SegmentId, BTreeSet<VersionId>> = CompactMap::default();
    let mut want = BTreeMap::new();
    for i in 1..=(3 * CHUNK_ROWS as u64) {
        let s = SegmentId::new(i * 3).unwrap();
        let set = BTreeSet::from([vid(i)]);
        map.insert(s, set.clone());
        want.insert(s, set);
        if i % 50_000 == 0 {
            map.fold();
        }
    }
    map.fold();
    check(&map, &want);
    for i in (1..=(3 * CHUNK_ROWS as u64)).step_by(3) {
        let s = SegmentId::new(i * 3).unwrap();
        map.remove(&s);
        want.remove(&s);
    }
    map.fold();
    check(&map, &want);
    assert!(map.get(&SegmentId::new(4).unwrap()).is_none());
}
