//! The `oracle` check: indexed reads against a canonical oracle (G-TIME,
//! G-ACL), over sampled tritemporal read contexts `(T, D, A, labels, L)`.
//!
//! For each sampled valid day `D` and assertion cutoff `A` (unbounded, and
//! bounded cutoffs on and just before the known assertion days, so that
//! fast, before-segment and straddling paths are all exercised), the
//! eligible versions returned by `lookup` must equal a direct evaluation
//! over the canonical state:
//!
//! * the version is alive (not erased, not withdrawn), not void, its
//!   lifecycle is in `L` and its ACL set is satisfied;
//! * under a bounded cutoff its `asserted_at` is known;
//! * if it is a member of its key's resolution set, it is the
//!   [`brute_force_winner`] of that set on `D` under `A`; otherwise it
//!   covers `D` and its assertion passes `A`.
//!
//! Under bounded cutoffs, `omitted.undated_versions` of a query must equal
//! the number of versions that pass every test but the assertion one only
//! because their `asserted_at` is unknown (it is `0` when unbounded).

use std::collections::BTreeSet;
use std::sync::Arc;

use normadb_query::context::resolve_labels;
use normadb_query::{LookupRequest, QueryEngine, QueryInput, QueryRequest};
use normadb_store::{DatabaseStore, Manifest};
use normadb_types::{
    brute_force_winner, Day, Identity, Lifecycle, NodeId, Permission, TargetType, VersionId,
};
use normadb_write::build::DatabaseSnapshot;

use super::{CheckResult, Issues, VerifyCheck};
use crate::content::created_batch;

/// At most this many days are sampled.
const ORACLE_DAYS: usize = 6;
/// At most this many bounded assertion cutoffs are sampled.
const ORACLE_CUTOFFS: usize = 4;
/// At most this many single labels are sampled.
const ORACLE_LABELS: usize = 4;

fn sample<T: Clone>(all: &[T], n: usize) -> Vec<T> {
    if all.len() <= n {
        return all.to_vec();
    }
    (0..n)
        .filter_map(|i| all.get(i * (all.len() - 1) / (n - 1).max(1)).cloned())
        .collect()
}

/// The canonical verdict on one version under `(D, A, L, labels)`.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum Verdict {
    Eligible,
    /// Excluded only because `asserted_at` is unknown under a bounded cutoff.
    Undated,
    Excluded,
}

#[derive(Clone, Copy)]
struct Oracle<'a> {
    snap: &'a DatabaseSnapshot,
}

impl Oracle<'_> {
    fn alive(self, v: VersionId) -> bool {
        let snap = self.snap;
        !snap.is_erased(TargetType::Version, v.get())
            && !snap
                .version(v)
                .and_then(|e| created_batch(e, |c| c.created_tx, |s| s.tx, |s| &s.batch_id))
                .is_some_and(|b| snap.is_withdrawn(&b))
    }

    fn verdict(
        self,
        v: VersionId,
        day: Day,
        cutoff: Option<Day>,
        life: &[Lifecycle],
        acl_ok: impl Fn(normadb_types::AclSetId) -> bool,
    ) -> Verdict {
        let snap = self.snap;
        let Some(e) = snap.version(v) else {
            return Verdict::Excluded;
        };
        let (Some(row), Some(s)) = (e.row(), e.state()) else {
            return Verdict::Excluded;
        };
        let passes = self.alive(v)
            && !row.void
            && s.valid_from <= day
            && day < s.valid_to
            && life.contains(&s.lifecycle)
            && acl_ok(s.acl_set_id);
        if !passes {
            return Verdict::Excluded;
        }
        if cutoff.is_some() && s.asserted_at.is_unknown() {
            return Verdict::Undated;
        }
        let effective = if snap.in_resolution_set(v) {
            snap.version_key(v).is_some_and(|k| {
                brute_force_winner(&snap.resolution_members(k), day, cutoff) == Some(v)
            })
        } else {
            s.asserted_at.passes_cutoff(cutoff)
        };
        if effective {
            Verdict::Eligible
        } else {
            Verdict::Excluded
        }
    }

    /// The eligible set and the undated count the canonical state yields
    /// for one read context. Synchronous on purpose: the ACL closure never
    /// lives across an `.await`, which keeps `check_oracle`'s future `Send`
    /// (api-types-send).
    fn expected(
        self,
        effective: &BTreeSet<String>,
        day: Day,
        cutoff: Option<Day>,
        life: &[Lifecycle],
    ) -> (BTreeSet<VersionId>, u64) {
        let snap = self.snap;
        let acl_ok = |id| snap.acl_set(id).is_some_and(|a| a.satisfies(effective));
        let mut want: BTreeSet<VersionId> = BTreeSet::new();
        let mut undated = 0u64;
        for (v, _) in snap.versions() {
            match self.verdict(v, day, cutoff, life, acl_ok) {
                Verdict::Eligible => {
                    want.insert(v);
                }
                Verdict::Undated => undated += 1,
                Verdict::Excluded => {}
            }
        }
        (want, undated)
    }
}

/// Sampled valid days: version starts and last days.
fn sample_days(snap: &DatabaseSnapshot) -> Vec<Day> {
    let mut days: BTreeSet<Day> = BTreeSet::new();
    for (_, e) in snap.versions() {
        if let Some(s) = e.state() {
            days.insert(s.valid_from);
            if let Some(d) = s.valid_to.0.checked_sub(1) {
                days.insert(Day(d));
            }
        }
    }
    let days: Vec<Day> = days
        .into_iter()
        .filter(|d| d.to_iso_string().is_some())
        .collect();
    sample(&days, ORACLE_DAYS)
}

/// Sampled cutoffs: unbounded first, then bounded cutoffs on and just
/// before the known assertion days of versions and their shadow records.
fn sample_cutoffs(snap: &DatabaseSnapshot) -> Vec<Option<Day>> {
    let mut known: BTreeSet<Day> = BTreeSet::new();
    for (v, e) in snap.versions() {
        if let Some(a) = e.state().and_then(|s| s.asserted_at.as_day()) {
            known.insert(a);
            known.extend(a.0.checked_sub(1).map(Day));
        }
        known.extend(snap.shadows_for(v).iter().map(|r| r.a));
    }
    let known: Vec<Day> = known
        .into_iter()
        .filter(|d| d.to_iso_string().is_some())
        .collect();
    std::iter::once(None)
        .chain(sample(&known, ORACLE_CUTOFFS).into_iter().map(Some))
        .collect()
}

pub(super) async fn check_oracle(store: &Arc<DatabaseStore>, head: &Manifest) -> CheckResult {
    let mut is = Issues::default();
    let pack = match store.read_pack(&head.pack).await {
        Ok(p) => p,
        Err(e) => {
            is.add("pack", head.pack.path.clone(), e.message().to_owned());
            return is.finish(VerifyCheck::Oracle);
        }
    };
    let snap = match DatabaseSnapshot::load_with_policy(
        store,
        head,
        normadb_write::build::SupersessionPolicy::from_pack(&pack),
    )
    .await
    {
        Ok(s) => s,
        Err(e) => {
            is.add("load", None, e.message().to_owned());
            return is.finish(VerifyCheck::Oracle);
        }
    };
    let oracle = Oracle { snap: &snap };

    let days = sample_days(&snap);
    let cutoffs = sample_cutoffs(&snap);
    let mut labels: BTreeSet<String> = BTreeSet::new();
    for set in snap.acl_sets().values() {
        labels.extend(set.allow().iter().cloned());
        labels.extend(set.deny().iter().cloned());
    }
    labels.remove(normadb_types::model::PUBLIC_LABEL);
    let labels: Vec<String> = labels.into_iter().collect();
    let mut label_sets: Vec<Vec<String>> = vec![Vec::new()];
    for l in sample(&labels, ORACLE_LABELS) {
        label_sets.push(vec![l]);
    }
    if labels.len() > 1 {
        label_sets.push(labels);
    }
    let lifecycles: [&[Lifecycle]; 3] = [
        &[Lifecycle::Proposed],
        &[Lifecycle::Verified],
        &[Lifecycle::Proposed, Lifecycle::Verified],
    ];
    let node_ids: Vec<NodeId> = snap.nodes().map(|n| n.row.node_id).collect();
    let class = pack
        .definition()
        .principal_class
        .first()
        .map_or_else(|| "human".to_owned(), |c| c.name.clone());
    let engine = QueryEngine::new(Arc::clone(store));

    for day in &days {
        let Some(iso) = day.to_iso_string() else {
            continue;
        };
        for ls in &label_sets {
            let who = match Identity::new(
                "normad-verify",
                class.clone(),
                ls.iter().cloned(),
                Vec::<String>::new(),
                [Permission::Read],
            ) {
                Ok(i) => i,
                Err(e) => {
                    is.add("oracle", None, e.message().to_owned());
                    continue;
                }
            };
            let Ok(effective) = resolve_labels(&who.labels, &who.permissions, None, false) else {
                continue;
            };
            for cutoff in &cutoffs {
                let cutoff = *cutoff;
                for life in lifecycles {
                    is.checked += 1;
                    let ctx = format!(
                        "as_of {iso} cutoff {} labels {ls:?} lifecycle {life:?}",
                        cutoff
                            .and_then(Day::to_iso_string)
                            .unwrap_or_else(|| "unbounded".to_owned())
                    );
                    let (want, undated) = oracle.expected(&effective, *day, cutoff, life);
                    let req = LookupRequest {
                        tx: Some(head.tx),
                        as_of: Some(iso.clone()),
                        assertion_cutoff: cutoff,
                        lifecycle: Some(life.to_vec()),
                        node_ids: node_ids.clone(),
                        ..LookupRequest::default()
                    };
                    let got: BTreeSet<VersionId> = match engine.lookup(&who, &req).await {
                        Ok(r) => r
                            .results
                            .iter()
                            .flatten()
                            .flat_map(|x| {
                                x.versions
                                    .iter()
                                    .map(normadb_query::LookupVersion::version_id)
                            })
                            .collect(),
                        Err(e) => {
                            is.add(
                                "oracle",
                                ctx.clone(),
                                format!("lookup failed: {}", e.message()),
                            );
                            continue;
                        }
                    };
                    if got != want {
                        let missing: Vec<_> = want.difference(&got).take(10).collect();
                        let extra: Vec<_> = got.difference(&want).take(10).collect();
                        is.add(
                            "oracle",
                            ctx.clone(),
                            format!(
                                "indexed lookup returns {} version(s), the canonical oracle {}; missing {missing:?}, extra {extra:?}",
                                got.len(),
                                want.len()
                            ),
                        );
                    }
                    if cutoff.is_none() {
                        continue;
                    }
                    let q = QueryRequest {
                        tx: Some(head.tx),
                        as_of: Some(iso.clone()),
                        assertion_cutoff: cutoff,
                        lifecycle: Some(life.to_vec()),
                        query: QueryInput {
                            text: Some("verify".to_owned()),
                            ..QueryInput::default()
                        },
                        closure: Some(None),
                        ..QueryRequest::default()
                    };
                    match engine.query(&who, &q).await {
                        Ok(r) if r.pack.omitted.undated_versions == undated => {}
                        Ok(r) => is.add(
                            "oracle",
                            ctx,
                            format!(
                                "omitted.undated_versions is {}, the canonical oracle counts {undated}",
                                r.pack.omitted.undated_versions
                            ),
                        ),
                        Err(e) => is.add(
                            "oracle",
                            ctx,
                            format!("query failed: {}", e.message()),
                        ),
                    }
                }
            }
        }
    }
    is.finish(VerifyCheck::Oracle)
}
