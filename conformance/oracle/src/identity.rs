//! Node identity: URIs, aliases and redirect classes.

use std::collections::BTreeSet;

use normadb_canonical::UriAliasRow;
use normadb_types::{NodeId, Tx};

use crate::{state_at, CanonicalOracle};

impl CanonicalOracle {
    /// The node with this URI.
    #[must_use]
    pub fn node_by_uri(&self, uri: &str) -> Option<NodeId> {
        self.nodes
            .values()
            .find(|n| n.uri == uri)
            .map(|n| n.node_id)
    }

    /// Every URI alias row (an erased node's aliases are gone), by alias.
    pub fn aliases(&self) -> impl Iterator<Item = &UriAliasRow> + '_ {
        self.aliases.values()
    }

    /// The node a URI names at `t`: the node whose canonical URI it is, or
    /// the node of an alias created at or before `t` (before redirects).
    #[must_use]
    pub fn node_by_uri_at(&self, uri: &str, t: Tx) -> Option<NodeId> {
        self.node_by_uri(uri).or_else(|| {
            self.aliases
                .get(uri)
                .filter(|a| a.created_tx <= t)
                .map(|a| a.node_id)
        })
    }

    /// Every URI of node `n` at `t`: its canonical URI (an erased node's
    /// tombstone URI) and its aliases created at or before `t`.
    pub fn uris_at(&self, n: NodeId, t: Tx) -> impl Iterator<Item = &str> + '_ {
        let aliases = self
            .aliases
            .values()
            .filter(move |a| a.node_id == n && a.created_tx <= t)
            .map(|a| a.uri.as_str());
        self.nodes
            .get(&n)
            .map(|r| r.uri.as_str())
            .into_iter()
            .chain(aliases)
    }

    /// Whether node `n` exists at `t`.
    pub(crate) fn node_exists(&self, n: NodeId, t: Tx) -> bool {
        self.node(n).is_some_and(|r| r.created_tx <= t)
    }

    /// The redirect target of `n` at `t`, if any.
    fn redirect(&self, n: NodeId, t: Tx) -> Option<NodeId> {
        state_at(self.node_states.get(&n)?, t, |s| s.tx).and_then(|s| s.redirect_to)
    }

    /// The survivor of `n` at `t`: redirects followed to the end (spec 01
    /// §9.2). Cycles are impossible (K11); a bound guards anyway.
    #[must_use]
    pub fn resolve(&self, n: NodeId, t: Tx) -> NodeId {
        let mut cur = n;
        for _ in 0..=self.nodes.len() {
            match self.redirect(cur, t) {
                Some(next) => cur = next,
                None => return cur,
            }
        }
        cur
    }

    /// Every node whose survivor at `t` is `s` (including `s`).
    #[must_use]
    pub fn members(&self, s: NodeId, t: Tx) -> BTreeSet<NodeId> {
        self.nodes
            .keys()
            .copied()
            .filter(|&n| self.node_exists(n, t) && self.resolve(n, t) == s)
            .collect()
    }
}
