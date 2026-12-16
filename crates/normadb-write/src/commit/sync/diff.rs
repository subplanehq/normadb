use crate::build::{
    InputAcl, InputEdgeState, InputReview, InputSpan, InputState, InputStateChange,
    InputStatePatchSet, ItemRef, TargetId, TargetRef,
};
use normadb_canonical::{EdgeStateRow, VersionStateRow};
use normadb_types::model::{FIRST_PACK_FLAG_BIT, LAST_PACK_FLAG_BIT};
use normadb_types::{
    AclSet, AclSetId, Assertion, Day, Flags, Lifecycle, NormaError, Result, Span, TargetType,
    Verdict, VersionId, DAY_MAX, DAY_MIN,
};

use super::plan::Planner;

const fn retracted(l: Lifecycle) -> Option<Lifecycle> {
    match l {
        Lifecycle::Verified => Some(Lifecycle::Retracted),
        Lifecycle::Proposed => Some(Lifecycle::Rejected),
        Lifecycle::Retracted | Lifecycle::Rejected => None,
    }
}

fn day_of(s: Option<&str>, sentinel: Day) -> Result<Day> {
    s.map_or(Ok(sentinel), Day::parse_iso)
}

pub(super) enum SpanCmp {
    Known(Span),
    New,
}

pub(super) fn span_matches(have: Option<&Span>, want: Option<&SpanCmp>) -> bool {
    match (have, want) {
        (None, None) => true,
        (Some(h), Some(SpanCmp::Known(w))) => h == w,
        _ => false,
    }
}

pub(super) enum VersionRes {
    New,
    Existing(VersionId),
}

pub(super) struct Cur<'r> {
    pub(super) valid_from: Day,
    pub(super) valid_to: Day,
    pub(super) asserted_at: Assertion,
    pub(super) end_asserted_at: Assertion,
    pub(super) lifecycle: Lifecycle,
    pub(super) tier: &'r str,
    pub(super) flags: Flags,
    pub(super) acl_set_id: AclSetId,
}

impl<'r> Cur<'r> {
    pub(super) fn version(s: &'r VersionStateRow) -> Self {
        Self {
            valid_from: s.valid_from,
            valid_to: s.valid_to,
            asserted_at: s.asserted_at,
            end_asserted_at: Assertion::UNKNOWN,
            lifecycle: s.lifecycle,
            tier: &s.tier,
            flags: s.flags,
            acl_set_id: s.acl_set_id,
        }
    }

    pub(super) fn edge(s: &'r EdgeStateRow) -> Self {
        Self {
            valid_from: s.valid_from,
            valid_to: s.valid_to,
            asserted_at: s.asserted_at,
            end_asserted_at: s.end_asserted_at,
            lifecycle: s.lifecycle,
            tier: &s.tier,
            flags: s.flags,
            acl_set_id: s.acl_set_id,
        }
    }
}

#[derive(Clone, Copy)]
struct Times {
    valid_from: Day,
    valid_to: Day,
    asserted_at: Assertion,
    end_asserted_at: Assertion,
}

pub(super) struct Wanted<'r> {
    pub(super) valid_from: Day,
    pub(super) valid_to: Day,
    pub(super) asserted_at: Assertion,
    pub(super) end_asserted_at: Assertion,
    pub(super) lifecycle: Lifecycle,
    pub(super) tier: &'r str,
    pub(super) flags: u32,
    pub(super) acl: AclSet,
}

pub(super) struct Diff {
    pub(super) set: InputStatePatchSet,
    pub(super) changed: bool,
    pub(super) moved: bool,
    pub(super) approve: bool,
}

impl<'a> Planner<'a> {
    pub(super) fn note(&self, own: Option<&str>) -> Option<String> {
        own.or(self.req.state_note.as_deref()).map(str::to_owned)
    }

    pub(super) fn correction(&self, own: Option<&str>) -> Option<String> {
        own.or(self.req.correction.as_deref()).map(str::to_owned)
    }

    fn flag_mask(&self, names: &[String]) -> Result<u32> {
        let mut mask = 0u32;
        for n in names {
            mask |= self.pack.flag_mask(n).ok_or_else(|| {
                NormaError::invalid_request(format!("flag {n:?} is not declared by the pack"))
            })?;
        }
        Ok(Flags(mask).pack_bits())
    }

    fn flag_names(&self, mask: u32) -> Vec<String> {
        (FIRST_PACK_FLAG_BIT..=LAST_PACK_FLAG_BIT)
            .filter(|b| {
                1u32.checked_shl(u32::from(*b))
                    .is_some_and(|m| mask & m != 0)
            })
            .filter_map(|b| self.pack.flag_name_by_bit(b).map(str::to_owned))
            .collect()
    }

    fn wanted<'r>(
        &self,
        times: Times,
        lifecycle: Lifecycle,
        tier: &'r str,
        flags: &[String],
        acl: &InputAcl,
    ) -> Result<Wanted<'r>> {
        Ok(Wanted {
            valid_from: times.valid_from,
            valid_to: times.valid_to,
            asserted_at: times.asserted_at,
            end_asserted_at: times.end_asserted_at,
            lifecycle,
            tier,
            flags: self.flag_mask(flags)?,
            acl: AclSet::new(
                acl.allow.iter().map(String::as_str),
                acl.deny.iter().map(String::as_str),
            )?,
        })
    }

    pub(super) fn wanted_version<'r>(&self, s: &'r InputState) -> Result<Wanted<'r>> {
        let times = Times {
            valid_from: day_of(s.valid_from.as_deref(), DAY_MIN)?,
            valid_to: day_of(s.valid_to.as_deref(), DAY_MAX)?,
            asserted_at: s.asserted_at,
            end_asserted_at: Assertion::UNKNOWN,
        };
        self.wanted(times, s.lifecycle, &s.tier, &s.flags, &s.acl)
    }

    pub(super) fn wanted_edge<'r>(&self, s: &'r InputEdgeState) -> Result<Wanted<'r>> {
        let times = Times {
            valid_from: day_of(s.valid_from.as_deref(), DAY_MIN)?,
            valid_to: day_of(s.valid_to.as_deref(), DAY_MAX)?,
            asserted_at: s.asserted_at,
            end_asserted_at: s.end_asserted_at,
        };
        self.wanted(times, s.lifecycle, &s.tier, &s.flags, &s.acl)
    }

    pub(super) fn diff(&self, cur: &Cur<'_>, want: &Wanted<'_>, edge: bool) -> Diff {
        let mut set = InputStatePatchSet::default();
        if want.valid_from != cur.valid_from {
            set.valid_from = Some(want.valid_from.to_iso_string());
        }
        if want.valid_to != cur.valid_to {
            set.valid_to = Some(want.valid_to.to_iso_string());
        }
        if want.asserted_at != cur.asserted_at {
            set.asserted_at = Some(want.asserted_at);
        }
        if edge && want.end_asserted_at != cur.end_asserted_at {
            set.end_asserted_at = Some(want.end_asserted_at);
        }
        let reviewed =
            want.lifecycle == Lifecycle::Proposed && cur.lifecycle == Lifecycle::Verified;
        if !reviewed {
            if want.lifecycle != cur.lifecycle {
                set.lifecycle = Some(want.lifecycle);
            }
            if want.tier != cur.tier {
                set.tier = Some(want.tier.to_owned());
            }
        }
        let have = cur.flags.pack_bits();
        set.flags_set = self.flag_names(want.flags & !have);
        set.flags_clear = self.flag_names(have & !want.flags);
        if self.snap.acl_set_id(&want.acl) != Some(cur.acl_set_id) {
            set.acl = Some(InputAcl {
                allow: want.acl.allow().to_vec(),
                deny: want.acl.deny().to_vec(),
            });
        }
        let moved = set.valid_from.is_some()
            || set.valid_to.is_some()
            || set.asserted_at.is_some()
            || set.end_asserted_at.is_some();
        let lifecycle = set.lifecycle.unwrap_or(cur.lifecycle);
        let tier = set.tier.as_deref().unwrap_or(cur.tier);
        let approve = lifecycle == Lifecycle::Verified
            && (cur.lifecycle != Lifecycle::Verified || tier != cur.tier);
        let changed = set != InputStatePatchSet::default();
        Diff {
            set,
            changed,
            moved,
            approve,
        }
    }

    pub(super) fn push_change(
        &mut self,
        target_type: TargetType,
        id: u64,
        set: InputStatePatchSet,
        correction: Option<String>,
        state_note: Option<String>,
    ) {
        self.batch.state_changes.push(InputStateChange {
            target: TargetId { target_type, id },
            set,
            correction,
            state_note,
            expect_tx: None,
        });
    }

    pub(super) fn retract(
        &mut self,
        target_type: TargetType,
        id: u64,
        lifecycle: Lifecycle,
        note: Option<String>,
    ) {
        if let Some(to) = retracted(lifecycle) {
            let set = InputStatePatchSet {
                lifecycle: Some(to),
                ..InputStatePatchSet::default()
            };
            self.push_change(target_type, id, set, None, note);
        }
    }

    pub(super) fn approve(&mut self, target_type: TargetType, item: ItemRef) {
        self.batch.reviews.push(InputReview {
            target: TargetRef { target_type, item },
            verdict: Verdict::Approve,
            tier: None,
            note: None,
        });
    }

    pub(super) fn resolve_span(&self, s: &InputSpan) -> Result<(InputSpan, SpanCmp)> {
        match &s.version {
            ItemRef::Id(id) => {
                let vid = VersionId::new(*id).ok_or_else(|| {
                    NormaError::invalid_request(format!("unknown version id {id}"))
                })?;
                Ok((
                    s.clone(),
                    SpanCmp::Known(Span::new(vid, s.byte_start, s.byte_len)),
                ))
            }
            ItemRef::Ref(name) => match self.refs.get(name) {
                Some(VersionRes::New) => Ok((s.clone(), SpanCmp::New)),
                Some(VersionRes::Existing(vid)) => Ok((
                    InputSpan {
                        version: ItemRef::Id(vid.get()),
                        byte_start: s.byte_start,
                        byte_len: s.byte_len,
                    },
                    SpanCmp::Known(Span::new(*vid, s.byte_start, s.byte_len)),
                )),
                None => Err(NormaError::invalid_request(format!(
                    "span ref {name:?} names no earlier item; refs are \"<uri>#<variant>\""
                ))),
            },
        }
    }
}
