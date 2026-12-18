//! The edge-scan endpoint rule of G-ACL.

use std::collections::BTreeMap;

use normadb_types::{EdgeId, NodeId};

use crate::cutoff::passes_cutoff;
use crate::{CanonicalOracle, OracleContext};

impl CanonicalOracle {
    /// Whether the caller's labels withhold node `n` at `ctx.tx` (G-ACL):
    /// its survivor has a version that is created, neither erased nor
    /// withdrawn, and asserted at or before the cutoff, and no such version
    /// has an ACL set the labels satisfy.
    #[must_use]
    pub fn acl_withheld(&self, ctx: &OracleContext, n: NodeId) -> bool {
        let t = ctx.tx;
        let mut live = false;
        for m in self.members(self.resolve(n, t), t) {
            let versions = self.keys.get(&m).into_iter().flat_map(BTreeMap::values);
            for &v in versions.flatten() {
                if self.version(v).is_none_or(|r| r.created_tx > t) || self.version_gone(v, t) {
                    continue;
                }
                let Some(st) = self
                    .version_state(v, t)
                    .filter(|st| passes_cutoff(st.asserted_at, ctx.cutoff))
                else {
                    continue;
                };
                if self.acl_ok(st.acl_set_id.get(), &ctx.labels) {
                    return false;
                }
                live = true;
            }
        }
        live
    }

    /// Whether an edge scan in `ctx` may list edge `e`: the caller's labels
    /// withhold neither endpoint (G-ACL).
    #[must_use]
    pub fn edge_ends_readable(&self, ctx: &OracleContext, e: EdgeId) -> bool {
        self.edge(e).is_some_and(|r| {
            [Some(r.src_node), r.dst_node]
                .into_iter()
                .flatten()
                .all(|n| !self.acl_withheld(ctx, n))
        })
    }
}
