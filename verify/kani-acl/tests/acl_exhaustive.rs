use std::collections::{BTreeMap, BTreeSet};

use normadb_kani_acl::spec::{is_canonical_form_of, label_is_valid, sequences, subsets, visible};
use normadb_query::acl::AclIndex;
use normadb_query::state::StateBitmaps;
use normadb_types::model::validate_label;
use normadb_types::{AclSet, AclSetId};
use roaring::RoaringBitmap;

const SET_LABELS: [&str; 5] = ["public", "team:a", "team:ab", "team:b", "wall:x"];

const CALLER_LABELS: [&str; 8] = [
    "public", "team:a", "team:ab", "team:b", "wall:x", "other:z", "Public", "team:",
];

const CANDIDATES: [&str; 10] = [
    "wall:x", "public", "team:ab", "team:a", "bad", "", ":x", "x:", "a::b", "Public",
];

fn owned(labels: &[&str]) -> BTreeSet<String> {
    labels.iter().map(|l| (*l).to_owned()).collect()
}

fn all_sets() -> Vec<(Vec<&'static str>, Vec<&'static str>, AclSet)> {
    let mut out = Vec::new();
    for allow in subsets(&SET_LABELS).into_iter().filter(|a| !a.is_empty()) {
        for deny in subsets(&SET_LABELS) {
            let set = AclSet::new(allow.clone(), deny.clone()).expect("valid labels");
            out.push((allow.clone(), deny, set));
        }
    }
    out
}

#[test]
fn satisfies_matches_spec() {
    let sets = all_sets();
    let callers = subsets(&CALLER_LABELS);
    for (allow, deny, set) in &sets {
        for caller in &callers {
            assert_eq!(
                set.satisfies(&owned(caller)),
                visible(allow, deny, caller),
                "allow {allow:?} deny {deny:?} caller {caller:?}"
            );
        }
    }
}

#[test]
fn new_is_canonical_and_validates() {
    let allows = sequences(&CANDIDATES, 3);
    let denies = sequences(&CANDIDATES, 2);
    for allow in &allows {
        for deny in &denies {
            let got = AclSet::new(allow.clone(), deny.clone());
            let should_accept =
                !allow.is_empty() && allow.iter().chain(deny.iter()).all(|l| label_is_valid(l));
            assert_eq!(got.is_ok(), should_accept, "allow {allow:?} deny {deny:?}");
            if let Ok(set) = got {
                assert!(is_canonical_form_of(set.allow(), allow), "allow {allow:?}");
                assert!(is_canonical_form_of(set.deny(), deny), "deny {deny:?}");
                let callers = subsets(&CALLER_LABELS);
                for caller in &callers {
                    assert_eq!(set.satisfies(&owned(caller)), visible(allow, deny, caller));
                }
            }
        }
    }
}

#[test]
fn validate_label_matches_spec() {
    for label in sequences(&["a", ":", "public", "b"], 4) {
        let label = label.concat();
        assert_eq!(
            validate_label(&label).is_ok(),
            label_is_valid(&label),
            "{label:?}"
        );
    }
    for len in 250..=260usize {
        let label = format!("n:{}", "v".repeat(len - 2));
        assert_eq!(validate_label(&label).is_ok(), len <= 256, "{len} bytes");
        assert_eq!(label_is_valid(&label), len <= 256, "{len} bytes");
    }
}

fn id(n: usize) -> AclSetId {
    AclSetId::new(u32::try_from(n).expect("small id")).expect("non-zero id")
}

fn spec_satisfied(
    family: &[(Vec<&str>, Vec<&str>, AclSet)],
    ids: &[AclSetId],
    caller: &[&str],
) -> RoaringBitmap {
    family
        .iter()
        .zip(ids)
        .filter(|((allow, deny, _), _)| visible(allow, deny, caller))
        .map(|(_, i)| i.get())
        .collect()
}

fn check_index(family: &[(Vec<&str>, Vec<&str>, AclSet)], ids: &[AclSetId]) {
    let map: BTreeMap<AclSetId, AclSet> = family
        .iter()
        .zip(ids)
        .map(|((_, _, s), i)| (*i, s.clone()))
        .collect();
    let index = AclIndex::new(&map);
    for caller in subsets(&CALLER_LABELS) {
        assert_eq!(
            index.satisfied(&owned(&caller)),
            spec_satisfied(family, ids, &caller),
            "caller {caller:?} family of {} sets",
            ids.len()
        );
    }
}

#[test]
fn acl_index_matches_spec_for_every_set_family_size() {
    let sets = all_sets();
    let ids: Vec<AclSetId> = (1..=sets.len()).map(id).collect();
    check_index(&sets, &ids);
    for (i, s) in sets.iter().enumerate() {
        check_index(std::slice::from_ref(s), &[id(i + 1)]);
    }
    for (i, a) in sets.iter().enumerate().step_by(7) {
        for (j, b) in sets.iter().enumerate().step_by(11) {
            if i != j {
                check_index(&[a.clone(), b.clone()], &[id(i + 1), id(j + 1)]);
            }
        }
    }
    check_index(&[], &[]);
}

fn bitmap(mask: u32, universe: &[u32]) -> RoaringBitmap {
    universe
        .iter()
        .enumerate()
        .filter(|(i, _)| mask & (1 << i) != 0)
        .map(|(_, v)| *v)
        .collect()
}

fn spec_restrict(
    acls: &[(u32, RoaringBitmap)],
    satisfied: &RoaringBitmap,
    cand: &RoaringBitmap,
) -> RoaringBitmap {
    let mut allowed = RoaringBitmap::new();
    for (aid, bm) in acls {
        if satisfied.contains(*aid) {
            for v in bm {
                allowed.insert(v);
            }
        }
    }
    cand.iter().filter(|v| allowed.contains(*v)).collect()
}

fn spec_acl_of(acls: &[(u32, RoaringBitmap)], vord: u32) -> u32 {
    for (aid, bm) in acls {
        if bm.contains(vord) {
            return *aid;
        }
    }
    0
}

const VORDS: [u32; 3] = [0, 1, 70_000];

#[test]
fn restrict_to_acl_and_acl_of_match_spec_small_segments() {
    let probe = [0u32, 1, 2, 70_000, u32::MAX];
    for entries in 0..=3usize {
        let id_choices = 3u32.pow(u32::try_from(entries).expect("small"));
        let bm_choices = 8u32.pow(u32::try_from(entries).expect("small"));
        for ids in 0..id_choices {
            for bms in 0..bm_choices {
                let acls: Vec<(u32, RoaringBitmap)> = (0..entries)
                    .map(|e| {
                        let e32 = u32::try_from(e).expect("small");
                        let aid = (ids / 3u32.pow(e32)) % 3 + 1;
                        let mask = (bms / 8u32.pow(e32)) % 8;
                        (aid, bitmap(mask, &VORDS))
                    })
                    .collect();
                let mut state = StateBitmaps::default();
                state.acls = acls.clone();
                for v in probe {
                    assert_eq!(state.acl_of(v), spec_acl_of(&acls, v), "{acls:?} vord {v}");
                }
                for sat in 0u32..16 {
                    let satisfied = bitmap(sat, &[1, 2, 3, 4]);
                    for c in 0u32..16 {
                        let cand = bitmap(c, &[0, 1, 2, 70_000]);
                        let mut got = cand.clone();
                        state.restrict_to_acl(&satisfied, &mut got);
                        assert_eq!(
                            got,
                            spec_restrict(&acls, &satisfied, &cand),
                            "{acls:?} satisfied {satisfied:?} cand {cand:?}"
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn acl_of_matches_spec_with_the_per_version_table() {
    let placements: [&[usize]; 7] = [&[], &[0], &[5], &[15], &[3, 9], &[16], &[2, 16]];
    let vords = [0u32, 1, 2, 3];
    let total = placements.len().pow(4);
    for sizes in [16usize, 17] {
        for code in 0..total {
            let mut acls: Vec<(u32, RoaringBitmap)> = (0..sizes)
                .map(|e| (u32::try_from(100 - e).expect("small"), RoaringBitmap::new()))
                .collect();
            let mut c = code;
            for v in vords {
                let place = placements[c % placements.len()];
                c /= placements.len();
                for &e in place {
                    if let Some((_, bm)) = acls.get_mut(e) {
                        bm.insert(v);
                    }
                }
            }
            if code % 5 == 0 {
                if let Some((_, bm)) = acls.get_mut(4) {
                    bm.insert(9_000);
                }
            }
            let mut state = StateBitmaps::default();
            state.acls = acls.clone();
            for v in [0u32, 1, 2, 3, 4, 9_000, 9_001, u32::MAX] {
                assert_eq!(state.acl_of(v), spec_acl_of(&acls, v), "{acls:?} vord {v}");
            }
        }
    }
}
