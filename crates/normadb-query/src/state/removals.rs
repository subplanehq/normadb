//! What a commit's erasures and purges remove (spec 01 §11, spec 03 §10,
//! W9): logical erasure hides content from the removing commit on, at
//! every read context, while older files may still hold it until
//! compaction and GC scrub them.

use std::collections::BTreeMap;

use normadb_canonical::{ErasureRow, WithdrawalRow};
use normadb_types::{NodeId, TargetType, Tx};
use normadb_write::build::snapshot::parse_target_type;
use normadb_write::build::{erasure_node, Removed};

/// The erased items and purged batches of one commit.
#[derive(Debug, Default)]
pub(crate) struct Removals {
    /// Every erased item, with the commit that first erased it.
    items: BTreeMap<(TargetType, u64), Tx>,
    /// Every batch withdrawn with `purge = true`, with the commit that
    /// withdrew it.
    purged: BTreeMap<String, Tx>,
    /// Erased nodes (`true`: the whole node, `false`: its attributes),
    /// derived from `items` once.
    nodes: BTreeMap<NodeId, bool>,
}

impl Removals {
    /// The removals recorded by `erasures` and `withdrawals` rows.
    pub(crate) fn from_rows<'a>(
        erasures: impl IntoIterator<Item = &'a ErasureRow>,
        withdrawals: impl IntoIterator<Item = &'a WithdrawalRow>,
    ) -> Self {
        let mut items: BTreeMap<(TargetType, u64), Tx> = BTreeMap::new();
        for e in erasures {
            if let Some(t) = parse_target_type(&e.target_type) {
                items
                    .entry((t, e.target_id))
                    .and_modify(|x| *x = (*x).min(e.tx))
                    .or_insert(e.tx);
            }
        }
        let mut purged: BTreeMap<String, Tx> = BTreeMap::new();
        for w in withdrawals.into_iter().filter(|w| w.purge) {
            purged
                .entry(w.batch_id.clone())
                .and_modify(|x| *x = (*x).min(w.tx))
                .or_insert(w.tx);
        }
        let mut nodes: BTreeMap<NodeId, bool> = BTreeMap::new();
        for &(t, id) in items.keys() {
            let whole = t == TargetType::Node;
            if whole || t == TargetType::NodeAttrs {
                if let Some(n) = erasure_node(id) {
                    *nodes.entry(n).or_insert(false) |= whole;
                }
            }
        }
        Self {
            items,
            purged,
            nodes,
        }
    }

    /// The erased nodes: `true` when the whole node is erased, `false`
    /// when only its attributes are.
    #[must_use]
    pub(crate) fn nodes(&self) -> &BTreeMap<NodeId, bool> {
        &self.nodes
    }

    /// Whether the content of item `(t, id)`, created by `batch`, is
    /// removed: the item is erased or its batch is purged.
    #[must_use]
    pub(crate) fn hides(&self, t: TargetType, id: u64, batch: Option<&str>) -> bool {
        self.items.contains_key(&(t, id)) || batch.is_some_and(|b| self.purged.contains_key(b))
    }

    /// Whether item `(t, id)` is erased.
    #[must_use]
    pub(crate) fn erased(&self, t: TargetType, id: u64) -> bool {
        self.items.contains_key(&(t, id))
    }

    /// Every removal, for [`removal_reaches`](normadb_write::build::removal_reaches).
    pub(crate) fn removed(&self) -> impl Iterator<Item = Removed<'_>> {
        self.items
            .iter()
            .map(|(&(t, id), &tx)| Removed::Item(t, id, tx))
            .chain(
                self.purged
                    .iter()
                    .map(|(b, &tx)| Removed::Batch(b.as_str(), tx)),
            )
    }
}
