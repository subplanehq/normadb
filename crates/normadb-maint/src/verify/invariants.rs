//! The `invariants` check: kernel invariants K1, K2, K4, K5, K8–K12, K14,
//! K15 and every pack invariant (including `edge_valid_within` against the
//! effective hull) over the whole current state. K13 is a property of a
//! state change and is enforced by the committer.
//!
//! K9 is evaluated over every resolution set (`verified`, not withdrawn,
//! erased included) under the active pack's supersession policy, which is
//! why the snapshot is built with it.
//!
//! A thin wrapper over [`normadb_write::commit::validate_snapshot_invariants`], the
//! single source of truth shared with the committer and `normad check`.

use normadb_store::offload::in_place;
use normadb_store::{DatabaseStore, Manifest};
use normadb_types::ErrorDetail;
use normadb_write::build::segment::LoadScope;
use serde_json::Value;

use super::{CheckResult, Issues, VerifyCheck, VerifyIssue};
use crate::content::{load_live_ordered, snapshot_of};

/// Evaluates the kernel invariants K1, K2, K4, K5, K8–K12, K14, K15 and every pack
/// invariant of the active pack over the whole state of `head` (also what
/// `normad check` reports).
///
/// Segments are loaded concurrently (bounded) and applied, with the
/// write-ahead log entries, in ascending ID order; a load failure reports the earliest failing segment, as a
/// sequential load does.
pub async fn check_invariants(store: &DatabaseStore, head: &Manifest) -> CheckResult {
    let mut is = Issues::default();
    let pack = match store.read_pack(&head.pack).await {
        Ok(p) => p,
        Err(e) => {
            is.add("pack", head.pack.path.clone(), e.message().to_owned());
            return is.finish(VerifyCheck::Invariants);
        }
    };
    let segs = match load_live_ordered(store, head, LoadScope::All).await {
        Ok(segs) => segs,
        Err((id, e)) => {
            is.add("load", format!("segment {id}"), e.message().to_owned());
            return is.finish(VerifyCheck::Invariants);
        }
    };
    let snap = snapshot_of(&pack, Some(head.tx), segs.iter().map(|(id, d)| (*id, d)));
    let rows: Vec<_> = segs.iter().map(|(_, d)| d).collect();
    let v = in_place(|| {
        normadb_write::commit::validate_snapshot_invariants(&pack, &head.next, &snap, &rows)
    });
    is.checked = v.checked;
    is.list.extend(v.errors.into_iter().map(issue_of));
    is.finish(VerifyCheck::Invariants)
}

/// Maps a structured validation detail onto a verify issue. A JSON target
/// `{"type": "version", "id": 42}` becomes `"version 42"`.
fn issue_of(d: ErrorDetail) -> VerifyIssue {
    VerifyIssue {
        rule: d.rule.unwrap_or_else(|| "invariant".to_owned()),
        target: d.target.map(|t| target_label(&t)),
        message: d.message,
    }
}

fn target_label(t: &Value) -> String {
    let scalar = |v: &Value| match v {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    };
    match (t.get("type"), t.get("id").or_else(|| t.get("ref"))) {
        (Some(ty), Some(id)) => format!("{} {}", scalar(ty), scalar(id)),
        _ => scalar(t),
    }
}

#[cfg(test)]
mod tests {
    use super::target_label;
    use serde_json::json;

    #[test]
    fn labels() {
        assert_eq!(
            target_label(&json!({"type": "version", "id": 42})),
            "version 42"
        );
        assert_eq!(
            target_label(&json!({"type": "uri", "id": "a:b"})),
            "uri a:b"
        );
        assert_eq!(target_label(&json!("facet x")), "facet x");
    }
}
