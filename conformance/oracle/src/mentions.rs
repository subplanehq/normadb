//! The mention-scan rule of G-ACL.

use std::collections::BTreeMap;

use normadb_canonical::MentionStateRow;
use normadb_types::{MentionId, NodeId, Tx};

use crate::{CanonicalOracle, OracleContext};

impl CanonicalOracle {
    /// The mentions a mention scan in `ctx` lists, in ID order, each with
    /// the survivor of the node it resolves to: created by `T`, not
    /// withdrawn at `T`, erased by no commit of the manifest, in a lifecycle
    /// state of `L`, held by a version the caller's labels satisfy, and not
    /// resolved to a node they withhold (G-ACL).
    #[must_use]
    pub fn mention_scan(&self, ctx: &OracleContext) -> Vec<(MentionId, Option<NodeId>)> {
        let t = ctx.tx;
        let mut states: BTreeMap<MentionId, BTreeMap<Tx, &MentionStateRow>> = BTreeMap::new();
        for s in self.segments.iter().flat_map(|s| &s.mention_state) {
            states.entry(s.mention_id).or_default().insert(s.tx, s);
        }
        let mut out = Vec::new();
        for m in self.segments.iter().flat_map(|s| &s.mentions) {
            let (id, v) = (m.mention_id, m.span.version_id);
            let Some(history) = states.get(&id).filter(|_| m.created_tx <= t) else {
                continue;
            };
            let gone = self.erased("mention", id.get())
                || history
                    .get(&m.created_tx)
                    .is_some_and(|s| self.withdrawn_at(&s.batch_id, t))
                || self.version_gone(v, t);
            let readable = self
                .version_state(v, t)
                .is_some_and(|s| self.acl_ok(s.acl_set_id.get(), &ctx.labels));
            let Some((_, now)) = history.range(..=t).next_back() else {
                continue;
            };
            if !gone
                && readable
                && ctx.lifecycle.contains(&now.lifecycle)
                && !now.node_id.is_some_and(|n| self.acl_withheld(ctx, n))
            {
                out.push((id, now.node_id.map(|n| self.resolve(n, t))));
            }
        }
        out.sort_unstable();
        out
    }
}
