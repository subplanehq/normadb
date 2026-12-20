//! Points an error's `param` at the item of a mutation request or staged
//! batch that caused it: [`BatchLocator`] finds the staged row a violation
//! names, and the request lists mirror the staged tables row for row.

use normadb_types::NormaError;
use normadb_write::build::InputTable;
use normadb_write::commit::BatchLocator;

use crate::error::ApiError;

/// Where the items of one mutation request sit in its body.
#[derive(Debug, Default)]
pub(super) struct Locator {
    /// The member the whole body stands for, when the endpoint takes a
    /// single item (`versions[0]` for `POST /versions`): its paths are
    /// reported relative to the body.
    pub(super) root: Option<&'static str>,
    /// The request's items, in the order of the staged tables.
    pub(super) items: BatchLocator,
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
        let at = self.items.find(e)?;
        if at.table == InputTable::Passages {
            return None;
        }
        let path = at.path();
        match self.root {
            Some(root) if path == root => None,
            Some(root) => path
                .strip_prefix(root)
                .and_then(|p| p.strip_prefix('.'))
                .map(str::to_owned),
            None => Some(path),
        }
    }
}

#[cfg(test)]
mod tests {
    use normadb_types::{ErrorCode, ErrorDetail, TargetType};
    use serde_json::{json, Value};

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
            root: None,
            items: BatchLocator {
                nodes: vec!["/a".to_owned(), "/b".to_owned()],
                versions: vec![None, Some("v1".to_owned())],
                edges: vec![Some("e1".to_owned())],
                state_changes: vec![(TargetType::Edge, 9), (TargetType::Version, 9)],
                ..BatchLocator::default()
            },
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
            items: BatchLocator {
                state_changes: vec![(TargetType::Version, 9)],
                ..BatchLocator::default()
            },
        };
        let k13 = violation("K13", json!({"type": "version", "id": 9}));
        assert_eq!(param(&l, k13).as_deref(), Some("correction"));
        let k3 = violation("K3", json!({"type": "version", "id": 9}));
        assert_eq!(param(&l, k3), None);
    }
}
