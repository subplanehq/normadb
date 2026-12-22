//! Finds the item of a staged batch that an error is about: a violation
//! names its target by request `ref` (new items), node `uri`, `type` and
//! `id` (the target of a state change), or `table` and `row` (a staged
//! row), and the locator finds that item's position among the batch's
//! rows, plus the field the violated rule is about.

use std::collections::BTreeMap;

use normadb_types::{NormaError, TargetType};
use serde_json::Value;

use crate::build::{AssignedIds, InputTable, StagedBatch, REJECT_NEEDS_REVIEW_RULE};

/// Where the items of one batch sit among its staged rows.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BatchLocator {
    /// The `uri` of each `nodes` row.
    pub nodes: Vec<String>,
    /// The `ref` of each `versions` row.
    pub versions: Vec<Option<String>>,
    /// The `ref` of each `edges` row.
    pub edges: Vec<Option<String>>,
    /// The `ref` of each `mentions` row.
    pub mentions: Vec<Option<String>>,
    /// The target of each `state_changes` row.
    pub state_changes: Vec<(TargetType, u64)>,
}

/// The staged row an error is about and, when its rule is about one field
/// of that row, the field.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct Located {
    /// The staged table.
    pub table: InputTable,
    /// The row within it.
    pub row: usize,
    /// The field of the row the violated rule is about.
    pub field: Option<&'static str>,
}

impl Located {
    /// The row as a path into the staged tables, such as
    /// `state_changes[1].correction`.
    #[must_use]
    pub fn path(&self) -> String {
        let mut path = format!("{}[{}]", self.table.name(), self.row);
        if let Some(field) = self.field {
            path.push('.');
            path.push_str(field);
        }
        path
    }
}

impl BatchLocator {
    /// The locator of the rows of `batch`.
    #[must_use]
    pub fn of_batch(batch: &StagedBatch) -> Self {
        Self {
            nodes: batch.nodes.iter().map(|n| n.uri.clone()).collect(),
            versions: batch.versions.iter().map(|v| v.ref_.clone()).collect(),
            edges: batch.edges.iter().map(|e| e.ref_.clone()).collect(),
            mentions: batch.mentions.iter().map(|m| m.ref_.clone()).collect(),
            state_changes: batch
                .state_changes
                .iter()
                .map(|c| (c.target.target_type, c.target.id))
                .collect(),
        }
    }

    /// The row the first violated rule of `e` is about (the first detail
    /// naming a target when no detail names a rule), when its target is a
    /// row of the batch.
    #[must_use]
    pub fn find(&self, e: &NormaError) -> Option<Located> {
        let rule = e.rule();
        let target = e
            .details()
            .iter()
            .filter(|d| d.target.is_some())
            .find(|d| rule.is_none() || d.rule.as_deref() == rule)?
            .target
            .as_ref()?;
        let (table, row) = self.item(target)?;
        Some(Located {
            table,
            row,
            field: rule.and_then(|r| field_of(table, r)),
        })
    }

    fn item(&self, target: &Value) -> Option<(InputTable, usize)> {
        let name = |key: &str| target.get(key).and_then(Value::as_str);
        if let Some(table) = name("table") {
            let table: InputTable = table.parse().ok()?;
            let row = target.get("row").and_then(Value::as_u64)?;
            return Some((table, usize::try_from(row).ok()?));
        }
        let by_ref = |list: &[Option<String>]| {
            let r = name("ref")?;
            list.iter().position(|x| x.as_deref() == Some(r))
        };
        let kind = name("type")?;
        let named = match kind {
            "node" => {
                let uri = name("uri")?;
                let i = self.nodes.iter().position(|n| n == uri)?;
                return Some((InputTable::Nodes, i));
            }
            "version" => by_ref(&self.versions).map(|i| (InputTable::Versions, i)),
            "edge" => by_ref(&self.edges).map(|i| (InputTable::Edges, i)),
            "mention" => by_ref(&self.mentions).map(|i| (InputTable::Mentions, i)),
            _ => None,
        };
        named.or_else(|| {
            let t: TargetType = kind.parse().ok()?;
            let id = target.get("id").and_then(Value::as_u64)?;
            let i = self.state_changes.iter().position(|c| *c == (t, id))?;
            Some((InputTable::StateChanges, i))
        })
    }
}

/// The field of a staged row a rule is about, where it is one field.
fn field_of(table: InputTable, rule: &str) -> Option<&'static str> {
    match (table, rule) {
        (InputTable::StateChanges, "K13") => Some("correction"),
        (InputTable::StateChanges, "K5" | "K7" | "K8" | "K14") => Some("set"),
        (InputTable::StateChanges, "expect_tx") => Some("expect_tx"),
        (InputTable::StateChanges, REJECT_NEEDS_REVIEW_RULE) => Some("set.lifecycle"),
        (InputTable::Resolutions, REJECT_NEEDS_REVIEW_RULE) => Some("lifecycle"),
        (InputTable::StateChanges, "expect_state_hash") => Some("expect_state_hash"),
        (InputTable::Versions | InputTable::Edges, "K5" | "K7" | "K9" | "K14") => Some("state"),
        (InputTable::Versions, "K12") => Some("evidence"),
        _ => None,
    }
}

/// Adds the request `ref` (a node's `uri`) to every violation target that
/// is an item of the rejected request: its assigned ID is never committed,
/// so only the name the client gave it identifies it.
pub(crate) fn name_new_targets(mut e: NormaError, assigned: &AssignedIds) -> NormaError {
    let mut names: BTreeMap<(&str, u64), (&str, &str)> = BTreeMap::new();
    for (uri, id) in &assigned.nodes {
        names.insert(("node", u64::from(id.get())), ("uri", uri));
    }
    for (r, id) in &assigned.versions {
        names.insert(("version", id.get()), ("ref", r));
    }
    for (r, id) in &assigned.edges {
        names.insert(("edge", id.get()), ("ref", r));
    }
    for (r, id) in &assigned.mentions {
        names.insert(("mention", id.get()), ("ref", r));
    }
    for d in e.details_mut() {
        let Some(Value::Object(t)) = d.target.as_mut() else {
            continue;
        };
        let key = t
            .get("type")
            .and_then(Value::as_str)
            .zip(t.get("id").and_then(Value::as_u64));
        if let Some((k, v)) = key.and_then(|key| names.get(&key)) {
            t.insert((*k).to_owned(), Value::String((*v).to_owned()));
        }
    }
    e
}

#[cfg(test)]
mod tests {
    use normadb_types::{EdgeId, ErrorCode, ErrorDetail, NodeId, VersionId};
    use serde_json::json;

    use super::*;

    fn violation(rule: &str, target: Value) -> NormaError {
        NormaError::with_details(
            ErrorCode::InvariantViolation,
            "bad",
            vec![ErrorDetail::rule(rule, "bad").with_target(target)],
        )
    }

    fn at(table: InputTable, row: usize, field: Option<&'static str>) -> Option<Located> {
        Some(Located { table, row, field })
    }

    #[test]
    fn violations_point_at_the_staged_row_and_field() {
        let l = BatchLocator {
            nodes: vec!["/a".to_owned(), "/b".to_owned()],
            versions: vec![None, Some("v1".to_owned())],
            edges: vec![Some("e1".to_owned())],
            state_changes: vec![(TargetType::Edge, 9), (TargetType::Version, 9)],
            ..BatchLocator::default()
        };
        let k13 = violation("K13", json!({"type": "version", "id": 9}));
        assert_eq!(
            l.find(&k13),
            at(InputTable::StateChanges, 1, Some("correction"))
        );
        let k5 = violation("K5", json!({"type": "version", "id": 4, "ref": "v1"}));
        assert_eq!(l.find(&k5), at(InputTable::Versions, 1, Some("state")));
        let k1 = violation("K1", json!({"type": "node", "id": 2, "uri": "/b"}));
        assert_eq!(l.find(&k1), at(InputTable::Nodes, 1, None));
        let edge = violation("K14", json!({"type": "edge", "id": 9}));
        assert_eq!(l.find(&edge), at(InputTable::StateChanges, 0, Some("set")));
        let unknown = violation("K9", json!({"type": "version", "id": 77}));
        assert_eq!(l.find(&unknown), None);
        let row = NormaError::with_details(
            ErrorCode::InvalidRequest,
            "1 invalid row",
            vec![ErrorDetail::new("bad").with_target(json!({"table": "edges", "row": 3}))],
        );
        assert_eq!(l.find(&row), at(InputTable::Edges, 3, None));
    }

    #[test]
    fn violations_of_new_items_name_their_request_ref() {
        let mut assigned = AssignedIds::default();
        assigned
            .versions
            .insert("v1".to_owned(), VersionId::new(7).unwrap());
        assigned
            .edges
            .insert("e1".to_owned(), EdgeId::new(3).unwrap());
        assigned
            .nodes
            .insert("/s/1".to_owned(), NodeId::new(4).unwrap());
        let e = NormaError::with_details(
            ErrorCode::InvariantViolation,
            "bad",
            vec![
                ErrorDetail::rule("K5", "bad"),
                ErrorDetail::rule("K9", "x").with_target(json!({"type": "version", "id": 7})),
                ErrorDetail::rule("K13", "y").with_target(json!({"type": "version", "id": 2})),
                ErrorDetail::rule("K1", "z").with_target(json!({"type": "node", "id": 4})),
                ErrorDetail::rule("K14", "w").with_target(json!({"type": "edge", "id": 3})),
            ],
        );
        let named = name_new_targets(e, &assigned);
        let targets: Vec<Option<&Value>> =
            named.details().iter().map(|d| d.target.as_ref()).collect();
        assert_eq!(
            targets,
            [
                None,
                Some(&json!({"type": "version", "id": 7, "ref": "v1"})),
                Some(&json!({"type": "version", "id": 2})),
                Some(&json!({"type": "node", "id": 4, "uri": "/s/1"})),
                Some(&json!({"type": "edge", "id": 3, "ref": "e1"})),
            ]
        );
    }
}
