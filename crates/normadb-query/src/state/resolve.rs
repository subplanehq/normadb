use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, OnceLock};

use normadb_pack::DomainPack;
use normadb_sidecar::bitmaps::{key_acl, key_flag, key_lifecycle, key_tier};
use normadb_sidecar::{BitmapsSidecar, PatchOverride, PatchSidecar, VersionStateOverride};
use normadb_types::{Lifecycle, NodeId, NormaError, Result, Tx};
use normadb_write::build::SnapshotView;
use roaring::RoaringBitmap;

use crate::acl::{vord_acl_table, SegmentAclLayout, VORD_ACL_TABLE_MIN_SETS};

/// The lifecycle, tier, flag and ACL bitmaps of one segment, decoded once.
#[derive(Clone, Debug, Default)]
pub struct StateBitmaps {
    /// `lifecycle/<state>` by lifecycle code.
    pub lifecycle: [RoaringBitmap; 4],
    /// `tier/<name>` with its rank, in pack order.
    pub tiers: Vec<(String, u8, RoaringBitmap)>,
    /// `flag/<name>` with its bit, for every flag the pack knows.
    pub flags: Vec<(u8, RoaringBitmap)>,
    /// `acl/<id>` for every ACL set present in the segment.
    pub acls: Vec<(u32, RoaringBitmap)>,
    /// `void`: the void versions (an immutable attribute).
    pub void: RoaringBitmap,
    pub(crate) acl_layout: OnceLock<Arc<SegmentAclLayout>>,
    pub(crate) vord_acl: OnceLock<Option<Arc<[u32]>>>,
}

impl StateBitmaps {
    pub(super) fn load(bitmaps: &BitmapsSidecar, pack: &DomainPack) -> Result<Self> {
        let mut lifecycle: [RoaringBitmap; 4] = Default::default();
        for l in Lifecycle::ALL {
            let slot = lifecycle
                .get_mut(usize::from(l.as_u8()))
                .ok_or_else(|| NormaError::corrupt("lifecycle code out of range"))?;
            *slot = bitmaps.get_or_empty(&key_lifecycle(l))?;
        }
        let mut tiers = Vec::with_capacity(pack.definition().tier.len());
        for t in &pack.definition().tier {
            tiers.push((
                t.name.clone(),
                t.rank,
                bitmaps.get_or_empty(&key_tier(&t.name))?,
            ));
        }
        let mut flags = Vec::new();
        for bit in 0u8..32 {
            if let Some(name) = pack.flag_name_by_bit(bit) {
                flags.push((bit, bitmaps.get_or_empty(&key_flag(name))?));
            }
        }
        let mut acls = Vec::new();
        for id in bitmaps
            .keys()
            .filter_map(|k| k.strip_prefix("acl/"))
            .filter_map(|id| id.parse::<u32>().ok())
        {
            acls.push((id, bitmaps.get_or_empty(&key_acl(id))?));
        }
        Ok(Self {
            lifecycle,
            tiers,
            flags,
            acls,
            void: bitmaps.void_versions()?,
            acl_layout: OnceLock::new(),
            vord_acl: OnceLock::new(),
        })
    }

    /// The id of the first ACL bitmap (in [`StateBitmaps::acls`] order)
    /// holding version `vord`, or 0 when none does. Segments with many ACL
    /// sets answer from a per-version table built on first use.
    #[must_use]
    pub fn acl_of(&self, vord: u32) -> u32 {
        if self.acls.len() >= VORD_ACL_TABLE_MIN_SETS {
            let table = self.vord_acl.get_or_init(|| vord_acl_table(&self.acls));
            if let Some(t) = table {
                return usize::try_from(vord)
                    .ok()
                    .and_then(|v| t.get(v))
                    .copied()
                    .unwrap_or(0);
            }
        }
        self.acl_of_scan(vord)
    }

    fn acl_of_scan(&self, vord: u32) -> u32 {
        self.acls
            .iter()
            .find(|(_, bm)| bm.contains(vord))
            .map_or(0, |(id, _)| *id)
    }

    /// Restricts `cand` to the versions whose ACL set is in `satisfied`:
    /// `cand ∩ ⋃{acl/<id> | id ∈ satisfied}`.
    pub fn restrict_to_acl(&self, satisfied: &RoaringBitmap, cand: &mut RoaringBitmap) {
        self.acl_layout
            .get_or_init(|| Arc::new(SegmentAclLayout::new(&self.acls)))
            .restrict(&self.acls, satisfied, cand);
    }
}

/// The state patch of a segment as applied by readers: override records
/// (with each overridden version's full current shadow list) by
/// `VersionOrd`, and tombstoned `EdgeOrd`s (spec 04 §11).
#[derive(Clone, Debug, Default)]
pub struct EffectivePatch {
    /// The commit of the patch, if the segment has one.
    pub tx: Option<Tx>,
    /// Override records.
    pub overrides: BTreeMap<u32, PatchOverride>,
    /// The overridden `VersionOrd`s (`vord`).
    pub vords: RoaringBitmap,
    /// Tombstoned graph entries.
    pub tombstones: RoaringBitmap,
}

impl EffectivePatch {
    pub(super) fn from_sidecar(p: &PatchSidecar) -> Self {
        Self {
            tx: Some(p.tx()),
            overrides: p.iter().map(|o| (o.ord.get(), o)).collect(),
            vords: p.vord_bitmap(),
            tombstones: p.tombstoned_edges().clone(),
        }
    }

    /// The overridden `VersionOrd`s.
    #[must_use]
    pub fn overridden(&self) -> RoaringBitmap {
        self.vords.clone()
    }

    /// The override of `vord`'s state, if any.
    #[must_use]
    pub fn state(&self, vord: u32) -> Option<&VersionStateOverride> {
        self.overrides.get(&vord).map(|o| &o.state)
    }

    /// Whether the segment has any patch content.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.overrides.is_empty() && self.tombstones.is_empty()
    }
}

/// The merged redirect table of a commit (spec 01 §9.2): every node's
/// final survivor and, per survivor, the nodes redirected to it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RedirectTable {
    survivor: BTreeMap<NodeId, NodeId>,
    redirected_from: BTreeMap<NodeId, Vec<NodeId>>,
}

impl RedirectTable {
    /// The table of the nodes of `snap` (one pass over them).
    #[must_use]
    pub fn of_snapshot(snap: &dyn SnapshotView) -> Self {
        let targets = snap
            .nodes()
            .filter_map(|n| Some((n.row.node_id, n.states.last()?.row.redirect_to?)))
            .collect();
        Self::from_targets(&targets)
    }

    /// Builds the table from each node's current `redirect_to`. Chains
    /// resolve to the final node; a cycle (never admitted by the committer)
    /// stops at the first repeated node.
    #[must_use]
    pub fn from_targets(targets: &BTreeMap<NodeId, NodeId>) -> Self {
        let mut survivor = BTreeMap::new();
        let mut redirected_from: BTreeMap<NodeId, Vec<NodeId>> = BTreeMap::new();
        let mut seen = BTreeSet::new();
        for &start in targets.keys() {
            seen.clear();
            let mut cur = start;
            while seen.insert(cur) {
                match targets.get(&cur) {
                    Some(&next) => cur = next,
                    None => break,
                }
            }
            if cur != start {
                survivor.insert(start, cur);
                redirected_from.entry(cur).or_default().push(start);
            }
        }
        for v in redirected_from.values_mut() {
            v.sort_unstable();
        }
        Self {
            survivor,
            redirected_from,
        }
    }

    /// The final survivor of `node` (itself when not redirected).
    #[must_use]
    #[inline]
    pub fn resolve(&self, node: NodeId) -> NodeId {
        self.survivor.get(&node).copied().unwrap_or(node)
    }

    /// The nodes redirected (directly or through a chain) to `survivor`,
    /// sorted by ID.
    #[inline]
    pub fn redirected_from(&self, survivor: NodeId) -> &[NodeId] {
        self.redirected_from
            .get(&survivor)
            .map_or(&[][..], Vec::as_slice)
    }

    /// `survivor` and every node redirected to it.
    #[must_use]
    pub fn members(&self, survivor: NodeId) -> Vec<NodeId> {
        self.members_iter(survivor).collect()
    }

    /// [`RedirectTable::members`] without the allocation, for hot loops
    /// (`mem-reuse-collections`): `survivor`, then the redirected nodes in
    /// ID order.
    #[inline]
    pub(crate) fn members_iter(&self, survivor: NodeId) -> impl Iterator<Item = NodeId> + '_ {
        std::iter::once(survivor).chain(self.redirected_from(survivor).iter().copied())
    }

    /// Whether any redirect exists.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.survivor.is_empty()
    }
}
