//! Points an error's `param` at the item of a mutation request that caused
//! it: a violation names its target by request `ref` (new items), node
//! `uri`, `type` and `id` (the target of a state change), or `table` and
//! `row` (a staged row), and the locator finds that item's position in the
//! request body.

use normadb_types::{NormaError, TargetType};
use serde_json::Value;

use crate::error::ApiError;

/// Where the items of one mutation request sit in its body.
#[derive(Debug, Default)]
pub(super) struct Locator {
    /// The member the whole body stands for, when the endpoint takes a
    /// single item (`versions[0]` for `POST /versions`): its paths are
    /// reported relative to the body.
    pub(super) root: Option<&'static str>,
    pub(super) nodes: Vec<String>,
    pub(super) versions: Vec<Option<String>>,
    pub(super) edges: Vec<Option<String>>,
    pub(super) mentions: Vec<Option<String>>,
    pub(super) state_changes: Vec<(TargetType, u64)>,
}

impl Locator {
    /// Sets the `param` of `e` from its first violated rule, unless it
    /// already names one.
    pub(super) fn locate(&self, mut e: ApiError) -> ApiError {
        if e.error.param().is_none() {
            if let Some(p) = self.param(&e.error) {
                e.error = e.error.with_param(p);
            }
        }
        e
    }

    fn param(&self, e: &NormaError) -> Option<String> {
        let rule = e.rule();
        if rule == Some("expected_head_tx") {
            return rule.map(str::to_owned);
        }
        let target = e
            .details()
            .iter()
            .find(|d| d.rule.as_deref() == rule)?
            .target
            .as_ref()?;
        let (list, i) = self.item(target)?;
        let mut path = format!("{list}[{i}]");
        if let Some(field) = rule.and_then(|r| field_of(list, r)) {
            path.push('.');
            path.push_str(field);
        }
        match self.root {
            Some(root) if path == root => None,
            Some(root) => path
                .strip_prefix(root)
                .and_then(|p| p.strip_prefix('.'))
                .map(str::to_owned),
            None => Some(path),
        }
    }

    fn item(&self, target: &Value) -> Option<(&'static str, usize)> {
        let name = |key: &str| target.get(key).and_then(Value::as_str);
        if let Some(table) = name("table") {
            let list = ROW_TABLES.iter().find(|t| **t == table)?;
            let row = target.get("row").and_then(Value::as_u64)?;
            return Some((list, usize::try_from(row).ok()?));
        }
        let by_ref = |list: &[Option<String>]| {
            let r = name("ref")?;
            list.iter().position(|x| x.as_deref() == Some(r))
        };
        let kind = name("type")?;
        let named = match kind {
            "node" => {
                let uri = name("uri")?;
                return Some(("nodes", self.nodes.iter().position(|n| n == uri)?));
            }
            "version" => by_ref(&self.versions).map(|i| ("versions", i)),
            "edge" => by_ref(&self.edges).map(|i| ("edges", i)),
            "mention" => by_ref(&self.mentions).map(|i| ("mentions", i)),
            _ => None,
        };
        named.or_else(|| {
            let t: TargetType = kind.parse().ok()?;
            let id = target.get("id").and_then(Value::as_u64)?;
            let i = self.state_changes.iter().position(|c| *c == (t, id))?;
            Some(("state_changes", i))
        })
    }
}

/// The staged tables whose rows are the request's items in request order
/// (inline passages are appended to `passages`, so it is not one of them).
const ROW_TABLES: [&str; 10] = [
    "nodes",
    "versions",
    "vectors",
    "edges",
    "mentions",
    "state_changes",
    "reviews",
    "resolutions",
    "redirects",
    "erasures",
];

/// The field of an item a rule is about, where it is one field.
fn field_of(list: &str, rule: &str) -> Option<&'static str> {
    match (list, rule) {
        ("state_changes", "K13") => Some("correction"),
        ("state_changes", "K5" | "K7" | "K8" | "K14") => Some("set"),
        ("state_changes", "expect_tx") => Some("expect_tx"),
        ("state_changes", "expect_state_hash") => Some("expect_state_hash"),
        ("versions" | "edges", "K5" | "K9" | "K14") => Some("state"),
        ("versions", "K12") => Some("evidence"),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use normadb_types::{ErrorCode, ErrorDetail};
    use serde_json::json;

    use super::*;

    fn violation(rule: &str, target: Value) -> ApiError {
        NormaError::with_details(
            ErrorCode::InvariantViolation,
            "bad",
            vec![ErrorDetail::rule(rule, "bad").with_target(target)],
        )
        .into()
    }

    fn locator() -> Locator {
        Locator {
            nodes: vec!["/a".to_owned(), "/b".to_owned()],
            versions: vec![None, Some("v1".to_owned())],
            edges: vec![Some("e1".to_owned())],
            state_changes: vec![(TargetType::Edge, 9), (TargetType::Version, 9)],
            ..Locator::default()
        }
    }

    fn param(l: &Locator, e: ApiError) -> Option<String> {
        l.locate(e).error.param().map(str::to_owned)
    }

    #[test]
    fn violations_point_at_the_request_item_and_field() {
        let l = locator();
        let k13 = violation("K13", json!({"type": "version", "id": 9}));
        assert_eq!(
            param(&l, k13).as_deref(),
            Some("state_changes[1].correction")
        );
        let k5 = violation("K5", json!({"type": "version", "id": 4, "ref": "v1"}));
        assert_eq!(param(&l, k5).as_deref(), Some("versions[1].state"));
        let k15 = violation("K15", json!({"type": "version", "id": 4, "ref": "v1"}));
        assert_eq!(param(&l, k15).as_deref(), Some("versions[1]"));
        let k1 = violation("K1", json!({"type": "node", "id": 2, "uri": "/b"}));
        assert_eq!(param(&l, k1).as_deref(), Some("nodes[1]"));
        let edge = violation("K14", json!({"type": "edge", "id": 9}));
        assert_eq!(param(&l, edge).as_deref(), Some("state_changes[0].set"));
        let unknown = violation("K9", json!({"type": "version", "id": 77}));
        assert_eq!(param(&l, unknown), None);
        let moved: ApiError = NormaError::with_details(
            ErrorCode::Conflict,
            "moved",
            vec![ErrorDetail::rule("expected_head_tx", "moved")],
        )
        .into();
        assert_eq!(param(&l, moved).as_deref(), Some("expected_head_tx"));
        let row: ApiError = NormaError::with_details(
            ErrorCode::InvalidRequest,
            "1 invalid row",
            vec![ErrorDetail::new("bad").with_target(json!({"table": "edges", "row": 3}))],
        )
        .into();
        assert_eq!(param(&l, row).as_deref(), Some("edges[3]"));
        let inline: ApiError = NormaError::with_details(
            ErrorCode::InvalidRequest,
            "1 invalid row",
            vec![ErrorDetail::new("bad").with_target(json!({"table": "passages", "row": 0}))],
        )
        .into();
        assert_eq!(param(&l, inline), None);
        let given: ApiError = NormaError::invariant("K13", "x").with_param("p").into();
        assert_eq!(param(&l, given).as_deref(), Some("p"));
    }

    #[test]
    fn single_item_bodies_report_paths_relative_to_the_body() {
        let l = Locator {
            root: Some("state_changes[0]"),
            state_changes: vec![(TargetType::Version, 9)],
            ..Locator::default()
        };
        let k13 = violation("K13", json!({"type": "version", "id": 9}));
        assert_eq!(param(&l, k13).as_deref(), Some("correction"));
        let k3 = violation("K3", json!({"type": "version", "id": 9}));
        assert_eq!(param(&l, k3), None);
    }
}
