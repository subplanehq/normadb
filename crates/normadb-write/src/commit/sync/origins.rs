//! Where each staged row of a sync plan comes from in the request, so an
//! error's `param` can name the request field at fault (`items[3].state`,
//! `edges[0].correction`, `missing_policy`).

use crate::build::{InputTable, StagedBatch};
use normadb_types::NormaError;

use crate::commit::locate::BatchLocator;

/// The part of a sync request that planned a row.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(crate) enum Origin {
    /// `items[i]`.
    Item(usize),
    /// `edges[i]`.
    Edge(usize),
    /// The `missing_policy` of a `scoped_reconcile`.
    MissingPolicy,
}

impl Origin {
    fn path(self) -> String {
        match self {
            Self::Item(i) => format!("items[{i}]"),
            Self::Edge(i) => format!("edges[{i}]"),
            Self::MissingPolicy => "missing_policy".to_owned(),
        }
    }

    /// The request path of the field of this origin that the field of a
    /// staged row stands for.
    fn field_path(self, field: Option<&str>) -> String {
        let field = match (self, field) {
            (Self::MissingPolicy, Some("correction")) => Some("correction"),
            (Self::MissingPolicy, _) => None,
            (_, Some("set")) => Some("state"),
            (_, Some("set.lifecycle")) => Some("state.lifecycle"),
            (_, Some(f @ ("state" | "correction" | "evidence"))) => Some(f),
            (_, _) => None,
        };
        let mut path = self.path();
        if let Some(f) = field {
            path.push('.');
            path.push_str(f);
        }
        path
    }

    /// `e` naming this origin as its `param`, unless it names one.
    pub(crate) fn name(self, e: NormaError) -> NormaError {
        if e.param().is_some() {
            return e;
        }
        e.with_param(self.path())
    }
}

/// The origin of every staged row of a plan. The planner handles one
/// origin at a time, so in every table the rows of an origin follow those
/// of the origin before it; each origin is kept with the table lengths
/// after it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct RowOrigins {
    spans: Vec<(Origin, [usize; InputTable::ALL.len()])>,
}

impl RowOrigins {
    /// Records that the rows `batch` gained since the last call come from
    /// `origin`.
    pub(crate) fn close(&mut self, origin: Origin, batch: &StagedBatch) {
        self.spans
            .push((origin, InputTable::ALL.map(|t| batch.table_len(t))));
    }

    fn of(&self, table: InputTable, row: usize) -> Option<Origin> {
        let k = InputTable::ALL.iter().position(|t| *t == table)?;
        self.spans
            .iter()
            .find(|(_, end)| row < end[k])
            .map(|(o, _)| *o)
    }
}

/// Points the errors of committing a sync plan at the request field at
/// fault.
#[derive(Clone, Debug)]
pub(crate) struct SyncLocator {
    rows: BatchLocator,
    origins: RowOrigins,
}

impl SyncLocator {
    /// The locator of the rows of `batch`, planned from `origins`.
    pub(crate) fn new(batch: &StagedBatch, origins: &RowOrigins) -> Self {
        Self {
            rows: BatchLocator::of_batch(batch),
            origins: origins.clone(),
        }
    }

    /// `e` with its `param` set to the request field its first violated
    /// rule is about, unless it names one.
    pub(crate) fn locate(&self, e: NormaError) -> NormaError {
        if e.param().is_some() {
            return e;
        }
        let param = self.rows.find(&e).and_then(|at| {
            let origin = self.origins.of(at.table, at.row)?;
            Some(origin.field_path(at.field))
        });
        match param {
            Some(p) => e.with_param(p),
            None => e,
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::build::{BatchMetadata, InputStateChange, InputStatePatchSet, TargetId};
    use normadb_types::{BatchId, ErrorCode, ErrorDetail, TargetType};
    use serde_json::json;

    use super::*;

    fn change(id: u64) -> InputStateChange {
        InputStateChange {
            target: TargetId {
                target_type: TargetType::Version,
                id,
            },
            set: InputStatePatchSet::default(),
            correction: None,
            state_note: None,
            expect_tx: None,
        }
    }

    #[test]
    fn rows_point_at_the_request_part_that_planned_them() {
        let mut batch = StagedBatch::new(BatchMetadata::new(BatchId::generate(), "t"));
        let mut origins = RowOrigins::default();
        origins.close(Origin::Item(0), &batch);
        batch.state_changes.push(change(5));
        origins.close(Origin::Item(1), &batch);
        batch.state_changes.push(change(6));
        origins.close(Origin::Edge(0), &batch);
        batch.state_changes.push(change(7));
        origins.close(Origin::MissingPolicy, &batch);
        let l = SyncLocator::new(&batch, &origins);
        let k13 = |id: u64| {
            NormaError::with_details(
                ErrorCode::InvariantViolation,
                "note",
                vec![ErrorDetail::rule("K13", "note")
                    .with_target(json!({"type": "version", "id": id}))],
            )
        };
        let param = |e: NormaError| l.locate(e).param().map(str::to_owned);
        assert_eq!(param(k13(5)).as_deref(), Some("items[1].correction"));
        assert_eq!(param(k13(6)).as_deref(), Some("edges[0].correction"));
        assert_eq!(param(k13(7)).as_deref(), Some("missing_policy.correction"));
        assert_eq!(param(k13(8)), None);
        let k5 = NormaError::with_details(
            ErrorCode::InvariantViolation,
            "dates",
            vec![
                ErrorDetail::rule("K5", "dates"),
                ErrorDetail::rule("K5", "x").with_target(json!({"type": "version", "id": 5})),
            ],
        );
        assert_eq!(param(k5).as_deref(), Some("items[1].state"));
        assert_eq!(param(k13(5).with_param("mine")).as_deref(), Some("mine"));
        assert_eq!(
            Origin::Item(2)
                .name(NormaError::invalid_request("x"))
                .param(),
            Some("items[2]")
        );
    }
}
