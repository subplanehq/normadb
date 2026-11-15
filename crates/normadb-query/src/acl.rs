//! The label → ACL-set inverted index of a commit (spec 01 §8.1,
//! spec 06 §3) and the per-segment ACL layout used by Stage 1.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use normadb_types::model::PUBLIC_LABEL;
use normadb_types::{AclSet, AclSetId};
use roaring::{MultiOps, RoaringBitmap};

/// For every label, the ACL sets naming it in `allow` and in `deny`.
///
/// [`AclIndex::satisfied`] equals the ids whose [`AclSet::satisfies`] holds,
/// computed from the caller's labels alone instead of a scan of every set.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct AclIndex {
    allow: BTreeMap<String, RoaringBitmap>,
    deny: BTreeMap<String, RoaringBitmap>,
    all: RoaringBitmap,
}

fn merge_join<'a>(
    postings: &'a BTreeMap<String, RoaringBitmap>,
    labels: &BTreeSet<String>,
) -> Vec<&'a RoaringBitmap> {
    let mut out = Vec::new();
    let mut held = labels.iter().peekable();
    let mut keyed = postings.iter().peekable();
    while let (Some(l), Some((k, b))) = (held.peek(), keyed.peek()) {
        match l.as_str().cmp(k.as_str()) {
            Ordering::Less => {
                held.next();
            }
            Ordering::Greater => {
                keyed.next();
            }
            Ordering::Equal => {
                out.push(*b);
                held.next();
                keyed.next();
            }
        }
    }
    out
}

fn holders(postings: &BTreeMap<String, RoaringBitmap>, labels: &BTreeSet<String>) -> RoaringBitmap {
    let lookups = labels.len().saturating_mul(log2_ceil(postings.len()));
    let mut hits: Vec<&RoaringBitmap> = if lookups > labels.len().saturating_add(postings.len()) {
        merge_join(postings, labels)
    } else {
        labels.iter().filter_map(|l| postings.get(l)).collect()
    };
    if !labels.contains(PUBLIC_LABEL) {
        hits.extend(postings.get(PUBLIC_LABEL));
    }
    hits.into_iter().union()
}

fn log2_ceil(n: usize) -> usize {
    usize::try_from(usize::BITS - n.leading_zeros()).unwrap_or(usize::MAX)
}

impl AclIndex {
    /// The index of `sets`.
    #[must_use]
    pub fn new(sets: &BTreeMap<AclSetId, AclSet>) -> Self {
        let mut allow: BTreeMap<String, RoaringBitmap> = BTreeMap::new();
        let mut deny: BTreeMap<String, RoaringBitmap> = BTreeMap::new();
        let mut all = RoaringBitmap::new();
        for (id, set) in sets {
            let id = id.get();
            all.insert(id);
            for l in set.allow() {
                allow.entry(l.clone()).or_default().insert(id);
            }
            for l in set.deny() {
                deny.entry(l.clone()).or_default().insert(id);
            }
        }
        Self { allow, deny, all }
    }

    /// Every indexed ACL set id.
    #[must_use]
    #[inline]
    pub fn all(&self) -> &RoaringBitmap {
        &self.all
    }

    /// The number of indexed ACL sets.
    #[must_use]
    #[inline]
    pub fn len(&self) -> u64 {
        self.all.len()
    }

    /// Whether no ACL set is indexed.
    #[must_use]
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.all.is_empty()
    }

    /// The ids of the sets `caller_labels` satisfies: `allow ∩ C ≠ ∅` and
    /// `deny ∩ C = ∅`, where `C` is `caller_labels` plus `public`.
    #[must_use]
    pub fn satisfied(&self, caller_labels: &BTreeSet<String>) -> RoaringBitmap {
        let mut out = holders(&self.allow, caller_labels);
        if !out.is_empty() {
            out -= holders(&self.deny, caller_labels);
        }
        out
    }
}

pub(crate) const VORD_ACL_TABLE_MIN_SETS: usize = 16;

#[derive(Clone, Debug, Default)]
pub(crate) struct SegmentAclLayout {
    ids: RoaringBitmap,
    by_id: Vec<(u32, usize)>,
    universe: RoaringBitmap,
    disjoint: bool,
}

impl SegmentAclLayout {
    pub(crate) fn new(acls: &[(u32, RoaringBitmap)]) -> Self {
        let mut by_id: Vec<(u32, usize)> = acls
            .iter()
            .enumerate()
            .map(|(i, (id, _))| (*id, i))
            .collect();
        by_id.sort_unstable();
        let ids: RoaringBitmap = by_id.iter().map(|(id, _)| *id).collect();
        let universe = acls.iter().map(|(_, b)| b).union();
        let total: u64 = acls.iter().map(|(_, b)| b.len()).sum();
        Self {
            ids,
            by_id,
            disjoint: total == universe.len(),
            universe,
        }
    }

    fn bitmaps_of<'a>(
        &'a self,
        acls: &'a [(u32, RoaringBitmap)],
        ids: &'a RoaringBitmap,
    ) -> impl Iterator<Item = &'a RoaringBitmap> + 'a {
        ids.iter().flat_map(move |id| {
            let start = self.by_id.partition_point(|(x, _)| *x < id);
            self.by_id
                .get(start..)
                .unwrap_or_default()
                .iter()
                .take_while(move |(x, _)| *x == id)
                .filter_map(move |(_, i)| acls.get(*i).map(|(_, b)| b))
        })
    }

    pub(crate) fn by_complement(&self, satisfied: &RoaringBitmap) -> bool {
        self.disjoint && self.ids.intersection_len(satisfied).saturating_mul(2) > self.ids.len()
    }

    pub(crate) fn restrict(
        &self,
        acls: &[(u32, RoaringBitmap)],
        satisfied: &RoaringBitmap,
        cand: &mut RoaringBitmap,
    ) {
        if self.by_complement(satisfied) {
            let unsatisfied = &self.ids - satisfied;
            *cand &= &self.universe;
            if !unsatisfied.is_empty() {
                *cand -= self.bitmaps_of(acls, &unsatisfied).union();
            }
        } else {
            let wanted = &self.ids & satisfied;
            *cand &= self.bitmaps_of(acls, &wanted).union();
        }
    }
}

const VORD_ACL_TABLE_MAX_SPARSITY: u64 = 4;

pub(crate) fn vord_acl_table(acls: &[(u32, RoaringBitmap)]) -> Option<Arc<[u32]>> {
    let held: u64 = acls.iter().map(|(_, b)| b.len()).sum();
    let size = acls
        .iter()
        .filter_map(|(_, b)| b.max())
        .max()
        .map_or(0, |m| u64::from(m).saturating_add(1));
    if size
        > held
            .saturating_mul(VORD_ACL_TABLE_MAX_SPARSITY)
            .saturating_add(1024)
    {
        return None;
    }
    let size = usize::try_from(size).ok()?;
    let mut table = vec![0u32; size];
    for (id, bm) in acls.iter().rev() {
        for v in bm {
            if let Some(slot) = usize::try_from(v).ok().and_then(|v| table.get_mut(v)) {
                *slot = *id;
            }
        }
    }
    Some(Arc::from(table))
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use normadb_types::model::MAX_ACL_LABELS;

    use super::*;

    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }

        fn below(&mut self, n: u64) -> u64 {
            self.next() % n
        }

        fn chance(&mut self, per_mille: u64) -> bool {
            self.below(1000) < per_mille
        }
    }

    fn id(x: u32) -> AclSetId {
        AclSetId::new(x).unwrap()
    }

    fn naive(sets: &BTreeMap<AclSetId, AclSet>, labels: &BTreeSet<String>) -> RoaringBitmap {
        sets.iter()
            .filter(|(_, s)| s.satisfies(labels))
            .map(|(i, _)| i.get())
            .collect()
    }

    fn subsets(universe: &[&str]) -> Vec<BTreeSet<String>> {
        (0u32..1 << universe.len())
            .map(|mask| {
                universe
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| mask & (1 << i) != 0)
                    .map(|(_, l)| (*l).to_owned())
                    .collect()
            })
            .collect()
    }

    fn bytes(b: &RoaringBitmap) -> Vec<u8> {
        let mut out = Vec::with_capacity(b.serialized_size());
        b.serialize_into(&mut out).unwrap();
        out
    }

    #[test]
    fn index_matches_satisfies_exhaustively() {
        let set_labels = ["public", "team:a", "team:b", "team:c", "wall:x"];
        let caller_labels = ["public", "team:a", "team:b", "team:c", "wall:x", "other:z"];
        let mut sets = BTreeMap::new();
        let mut next = 1u32;
        for allow in subsets(&set_labels).into_iter().filter(|s| !s.is_empty()) {
            for deny in subsets(&set_labels) {
                sets.insert(id(next), AclSet::new(allow.clone(), deny).unwrap());
                next += 1;
            }
        }
        assert_eq!(sets.len(), 31 * 32);
        let index = AclIndex::new(&sets);
        assert_eq!(index.len(), 31 * 32);
        assert_eq!(
            index.all(),
            &sets.keys().map(|k| k.get()).collect::<RoaringBitmap>()
        );
        for caller in subsets(&caller_labels) {
            let got = index.satisfied(&caller);
            assert_eq!(got, naive(&sets, &caller), "{caller:?}");
            assert_eq!(got, crate::context::satisfied_acl_sets(&sets, &caller));
        }
    }

    #[test]
    fn index_edge_cases() {
        let empty = AclIndex::new(&BTreeMap::new());
        assert!(empty.is_empty());
        assert!(empty.satisfied(&BTreeSet::new()).is_empty());
        let sets = BTreeMap::from([
            (id(1), AclSet::public()),
            (id(2), AclSet::new(["public"], ["public"]).unwrap()),
            (
                id(3),
                AclSet::new(["team:a"], Vec::<String>::new()).unwrap(),
            ),
            (
                id(4),
                AclSet::new(["public", "team:a"], ["wall:x"]).unwrap(),
            ),
            (id(9), AclSet::new(["team:b"], ["team:b"]).unwrap()),
        ]);
        let index = AclIndex::new(&sets);
        let labels = |ls: &[&str]| ls.iter().map(|l| (*l).to_owned()).collect::<BTreeSet<_>>();
        for caller in [
            labels(&[]),
            labels(&["public"]),
            labels(&["team:a"]),
            labels(&["team:a", "wall:x"]),
            labels(&["team:b"]),
            labels(&["wall:x"]),
        ] {
            assert_eq!(
                index.satisfied(&caller),
                naive(&sets, &caller),
                "{caller:?}"
            );
        }
        assert_eq!(
            index.satisfied(&BTreeSet::new()),
            RoaringBitmap::from_iter([1, 4])
        );
    }

    #[test]
    fn index_matches_satisfies_randomly() {
        let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
        let pool: Vec<String> = (0..64)
            .map(|i| format!("ns{}:{i}", i % 4))
            .chain([PUBLIC_LABEL.to_owned()])
            .collect();
        let pick = |rng: &mut Rng, n: u64| -> Vec<String> {
            (0..n)
                .filter_map(|_| pool.get(usize::try_from(rng.below(65)).unwrap()).cloned())
                .collect()
        };
        for round in 0..40u64 {
            let mut sets = BTreeMap::new();
            for i in 0..rng.below(400) {
                let n_allow = 1 + rng.below(6);
                let n_deny = rng.below(4);
                let allow = pick(&mut rng, n_allow);
                let deny = if rng.chance(500) {
                    pick(&mut rng, n_deny)
                } else {
                    Vec::new()
                };
                let key = u32::try_from(1 + i * (1 + round % 3)).unwrap();
                sets.insert(id(key), AclSet::new(allow, deny).unwrap());
            }
            let index = AclIndex::new(&sets);
            for _ in 0..30 {
                let n = rng.below(70);
                let caller: BTreeSet<String> = pick(&mut rng, n).into_iter().collect();
                assert_eq!(index.satisfied(&caller), naive(&sets, &caller));
            }
        }
    }

    #[test]
    fn index_with_maximal_label_sets() {
        let many: Vec<String> = (0..MAX_ACL_LABELS)
            .map(|i| format!("team:{i:05}"))
            .collect();
        let caller: BTreeSet<String> = many.iter().take(MAX_ACL_LABELS - 1).cloned().collect();
        let sets = BTreeMap::from([
            (
                id(1),
                AclSet::new(many.clone(), Vec::<String>::new()).unwrap(),
            ),
            (
                id(2),
                AclSet::new(["team:99999"], Vec::<String>::new()).unwrap(),
            ),
            (
                id(3),
                AclSet::new(["public"], many.iter().skip(MAX_ACL_LABELS - 1).cloned()).unwrap(),
            ),
            (
                id(4),
                AclSet::new(["public"], many.iter().take(1).cloned()).unwrap(),
            ),
            (
                id(5),
                AclSet::new(
                    many.iter().skip(MAX_ACL_LABELS - 1).cloned(),
                    Vec::<String>::new(),
                )
                .unwrap(),
            ),
        ]);
        let index = AclIndex::new(&sets);
        let got = index.satisfied(&caller);
        assert_eq!(got, naive(&sets, &caller));
        assert_eq!(got, RoaringBitmap::from_iter([1, 3]));
        let few: BTreeSet<String> = many.iter().skip(10).take(2).cloned().collect();
        assert_eq!(index.satisfied(&few), naive(&sets, &few));
    }

    fn direct(
        acls: &[(u32, RoaringBitmap)],
        satisfied: &RoaringBitmap,
        cand: &RoaringBitmap,
    ) -> RoaringBitmap {
        let mut acl = RoaringBitmap::new();
        for (i, bm) in acls {
            if satisfied.contains(*i) {
                acl |= bm;
            }
        }
        cand & acl
    }

    fn random_acls(
        rng: &mut Rng,
        sets: u32,
        rows: u32,
        overlap: bool,
        dup_ids: bool,
    ) -> Vec<(u32, RoaringBitmap)> {
        let mut acls: Vec<(u32, RoaringBitmap)> = (1..=sets)
            .map(|i| (i * 2 + 1, RoaringBitmap::new()))
            .collect();
        if acls.is_empty() {
            return acls;
        }
        let len = u64::try_from(acls.len()).unwrap();
        for v in 0..rows {
            if rng.chance(100) {
                continue;
            }
            let k = usize::try_from(rng.below(len)).unwrap();
            acls[k].1.insert(v);
            if overlap && rng.chance(30) {
                let k2 = usize::try_from(rng.below(len)).unwrap();
                acls[k2].1.insert(v);
            }
        }
        if dup_ids && acls.len() > 2 {
            let dup = acls[1].0;
            acls[2].0 = dup;
        }
        let mut order: Vec<usize> = (0..acls.len()).collect();
        for i in (1..order.len()).rev() {
            let j = usize::try_from(rng.below(u64::try_from(i + 1).unwrap())).unwrap();
            order.swap(i, j);
        }
        order.into_iter().map(|i| acls[i].clone()).collect()
    }

    #[test]
    fn complement_union_is_bit_identical() {
        let mut rng = Rng(0x0123_4567_89ab_cdef);
        let mut paths = [0usize; 2];
        for round in 0..200u32 {
            let sets = round % 37;
            let rows = 1 + u32::try_from(rng.below(5000)).unwrap();
            let overlap = round % 5 == 0;
            let dup_ids = round % 7 == 0;
            let acls = random_acls(&mut rng, sets, rows, overlap, dup_ids);
            let layout = SegmentAclLayout::new(&acls);
            for per_mille in [0, 100, 400, 500, 501, 600, 900, 1000] {
                let mut satisfied: RoaringBitmap = acls
                    .iter()
                    .map(|(i, _)| *i)
                    .filter(|_| rng.chance(per_mille))
                    .collect();
                satisfied.extend((0..10).map(|_| 2 * u32::try_from(rng.below(1000)).unwrap()));
                let cand: RoaringBitmap = if round % 3 == 0 {
                    (0..rows + 10).collect()
                } else {
                    (0..rows + 10).filter(|_| rng.chance(700)).collect()
                };
                let want = direct(&acls, &satisfied, &cand);
                let mut got = cand.clone();
                layout.restrict(&acls, &satisfied, &mut got);
                assert_eq!(got, want, "round {round} per_mille {per_mille}");
                assert_eq!(bytes(&got), bytes(&want));
                paths[usize::from(layout.by_complement(&satisfied))] += 1;
            }
        }
        assert!(paths[0] > 100 && paths[1] > 100, "{paths:?}");
    }

    #[test]
    fn complement_never_used_for_overlapping_bitmaps() {
        let acls = vec![
            (1, RoaringBitmap::from_iter([1, 2, 3])),
            (2, RoaringBitmap::from_iter([3, 4])),
            (3, RoaringBitmap::from_iter([5])),
        ];
        let layout = SegmentAclLayout::new(&acls);
        let satisfied = RoaringBitmap::from_iter([1, 3]);
        assert!(!layout.by_complement(&satisfied));
        let mut cand: RoaringBitmap = (0..10).collect();
        layout.restrict(&acls, &satisfied, &mut cand);
        assert_eq!(cand, RoaringBitmap::from_iter([1, 2, 3, 5]));

        let disjoint = vec![
            (1, RoaringBitmap::from_iter([1, 2])),
            (2, RoaringBitmap::from_iter([3, 4])),
            (3, RoaringBitmap::from_iter([5])),
        ];
        let layout = SegmentAclLayout::new(&disjoint);
        assert!(layout.by_complement(&satisfied));
        let mut cand: RoaringBitmap = (0..10).collect();
        layout.restrict(&disjoint, &satisfied, &mut cand);
        assert_eq!(cand, RoaringBitmap::from_iter([1, 2, 5]));
    }

    #[test]
    fn vord_table_matches_first_bitmap() {
        let mut rng = Rng(0xdead_beef_cafe_f00d);
        for round in 0..60u32 {
            let rows = 1 + u32::try_from(rng.below(3000)).unwrap();
            let acls = random_acls(
                &mut rng,
                1 + round % 40,
                rows,
                round % 2 == 0,
                round % 3 == 0,
            );
            let scan = |v: u32| {
                acls.iter()
                    .find(|(_, b)| b.contains(v))
                    .map_or(0, |(i, _)| *i)
            };
            let table = vord_acl_table(&acls).unwrap();
            for v in 0..rows + 50 {
                let got = usize::try_from(v)
                    .ok()
                    .and_then(|v| table.get(v))
                    .copied()
                    .unwrap_or(0);
                assert_eq!(got, scan(v), "round {round} vord {v}");
            }
        }
        let sparse = vec![(1, RoaringBitmap::from_iter([0, u32::MAX]))];
        assert!(vord_acl_table(&sparse).is_none());
        assert_eq!(vord_acl_table(&[]).map(|t| t.len()), Some(0));
    }

    fn timed<T>(runs: usize, mut f: impl FnMut() -> T) -> (T, Duration) {
        let mut best = Duration::MAX;
        let mut out = f();
        for _ in 0..runs {
            let start = Instant::now();
            out = f();
            best = best.min(start.elapsed());
        }
        (out, best)
    }

    #[test]
    fn satisfied_lookup_and_stage1_at_scale() {
        let n: u32 = if cfg!(debug_assertions) {
            20_000
        } else {
            500_000
        };
        let mut sets = BTreeMap::new();
        for i in 1..=n {
            let set = if i % 100 == 0 {
                AclSet::new([format!("team:{i}")], Vec::<String>::new())
            } else if i % 1000 == 1 {
                AclSet::new(["public"], ["wall:x"])
            } else {
                Ok(AclSet::public())
            };
            sets.insert(id(i), set.unwrap());
        }
        let index = AclIndex::new(&sets);
        let mut caller: BTreeSet<String> = (1..=n)
            .filter(|i| i % 200 == 0)
            .take(MAX_ACL_LABELS - 2)
            .map(|i| format!("team:{i}"))
            .collect();
        caller.insert("wall:x".to_owned());
        caller.insert(PUBLIC_LABEL.to_owned());
        assert!(caller.len() <= MAX_ACL_LABELS);

        let (satisfied, lookup) = timed(15, || index.satisfied(&caller));
        assert_eq!(satisfied, naive(&sets, &caller));

        let acls: Vec<(u32, RoaringBitmap)> = (1..=n)
            .map(|i| (i, RoaringBitmap::from_iter([2 * (i - 1), 2 * (i - 1) + 1])))
            .collect();
        let bitmaps = crate::state::StateBitmaps {
            acls,
            ..Default::default()
        };
        let cand: RoaringBitmap = (0..2 * n + 7).collect();
        let want = direct(&bitmaps.acls, &satisfied, &cand);
        let (got, stage1) = timed(15, || {
            let mut c = cand.clone();
            bitmaps.restrict_to_acl(&satisfied, &mut c);
            c
        });
        assert_eq!(got, want);
        assert_eq!(bytes(&got), bytes(&want));
        assert_eq!(bitmaps.acl_of(2 * (n - 1)), n);
        assert_eq!(bitmaps.acl_of(2 * n + 3), 0);

        if !cfg!(debug_assertions) {
            assert!(
                lookup <= Duration::from_millis(1),
                "satisfied-set lookup {lookup:?}"
            );
            assert!(
                stage1 <= Duration::from_millis(2),
                "stage 1 ACL restriction {stage1:?}"
            );
        }
    }
}
