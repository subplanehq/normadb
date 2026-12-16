use normadb_canonical::{EdgeStateRow, VersionRow, VersionStateRow};
use normadb_types::{Day, ErrorDetail, Span, Tx, DAY_MAX};
use serde_json::{json, Value};

use crate::commit::context::has_correction;
use crate::commit::validate::{day, push, tgt, Validator};

/// K4: a version's `text_len` and `text_sha256` match its text.
pub(crate) fn check_text(errors: &mut Vec<ErrorDetail>, v: &VersionRow, text: &str) {
    let t = || tgt("version", v.version_id.get());
    let len = text.len();
    if u64::try_from(len).ok() != Some(u64::from(v.text_len)) {
        push(
            errors,
            "K4",
            t(),
            format!(
                "text_len {} does not match the text's {len} bytes",
                v.text_len
            ),
        );
    }
    if normadb_types::Sha256::digest(text.as_bytes()) != v.text_sha256 {
        push(errors, "K4", t(), "text_sha256 does not match the text");
    }
}

/// K4: a span lies within `text` on UTF-8 boundaries. `owner` and `what`
/// are only evaluated when the span is invalid, so a valid span allocates
/// nothing.
pub(crate) fn check_span(
    errors: &mut Vec<ErrorDetail>,
    owner: impl Fn() -> Value,
    what: impl std::fmt::Display,
    s: &Span,
    text: &str,
) {
    if let Err(e) = s.validate_against_text(text) {
        push(
            errors,
            "K4",
            owner(),
            format!("{what} over version {}: {}", s.version_id, e.message()),
        );
    }
}

/// K5: `valid_from < valid_to`. `target` is only built for a violation.
pub(crate) fn check_interval(
    errors: &mut Vec<ErrorDetail>,
    target: impl Fn() -> Value,
    vf: Day,
    vt: Day,
) {
    if vf >= vt {
        push(
            errors,
            "K5",
            target(),
            format!("valid_from {} is not before valid_to {}", day(vf), day(vt)),
        );
    }
}

/// K14 on one edge state row: assertion days are valid, `end_asserted_at`
/// is unknown while the edge is open, and not before `asserted_at`.
pub(crate) fn check_edge_assertion(errors: &mut Vec<ErrorDetail>, s: &EdgeStateRow) {
    let t = || tgt("edge", s.edge_id.get());
    if !s.asserted_at.is_valid() {
        push(errors, "K14", t(), "asserted_at is not a valid day");
    }
    if !s.end_asserted_at.is_valid() {
        push(errors, "K14", t(), "end_asserted_at is not a valid day");
    }
    if s.valid_to == DAY_MAX && s.end_asserted_at.is_known() {
        push(
            errors,
            "K14",
            t(),
            format!(
                "an open edge (valid_to = ∞) cannot have end_asserted_at {}",
                s.end_asserted_at
            ),
        );
    }
    if let (Some(a), Some(e)) = (s.asserted_at.as_day(), s.end_asserted_at.as_day()) {
        if e < a {
            push(
                errors,
                "K14",
                t(),
                format!(
                    "end_asserted_at {} is before asserted_at {}",
                    day(e),
                    day(a)
                ),
            );
        }
    }
}

/// A version state row's `asserted_at` is a valid day (reported under K5,
/// with the other time coordinates).
pub(crate) fn check_version_assertion(errors: &mut Vec<ErrorDetail>, s: &VersionStateRow) {
    if !s.asserted_at.is_valid() {
        push(
            errors,
            "K5",
            tgt("version", s.version_id.get()),
            "asserted_at is not a valid day",
        );
    }
}

/// K13 for a version: with a known previous `asserted_at`, changing
/// `valid_from`, `valid_to` or `asserted_at` needs a non-empty `correction`
/// on the new row. Uses only the previous and new canonical rows.
pub(crate) fn check_version_correction(
    errors: &mut Vec<ErrorDetail>,
    prev: &VersionStateRow,
    new: &VersionStateRow,
) {
    if prev.asserted_at.is_unknown() {
        return;
    }
    let moved = (prev.valid_from, prev.valid_to, prev.asserted_at)
        != (new.valid_from, new.valid_to, new.asserted_at);
    if moved && !has_correction(new.correction.as_deref()) {
        push(
            errors,
            "K13",
            tgt("version", new.version_id.get()),
            format!(
                "changing the time coordinates of a version asserted {} ([{}, {}) asserted {} to [{}, {}) asserted {}) is a correction and needs a correction note",
                prev.asserted_at,
                day(prev.valid_from),
                day(prev.valid_to),
                prev.asserted_at,
                day(new.valid_from),
                day(new.valid_to),
                new.asserted_at
            ),
        );
    }
}

/// K13 for an edge: as for versions, with `end_asserted_at` too, except
/// that an open end may be closed once without a note when
/// `end_asserted_at` is supplied in the same change and `valid_from` and
/// `asserted_at` are unchanged (spec 01 §5.9).
pub(crate) fn check_edge_correction(
    errors: &mut Vec<ErrorDetail>,
    prev: &EdgeStateRow,
    new: &EdgeStateRow,
) {
    if prev.asserted_at.is_unknown() {
        return;
    }
    let moved = (
        prev.valid_from,
        prev.valid_to,
        prev.asserted_at,
        prev.end_asserted_at,
    ) != (
        new.valid_from,
        new.valid_to,
        new.asserted_at,
        new.end_asserted_at,
    );
    if !moved || has_correction(new.correction.as_deref()) {
        return;
    }
    let closes_open_end = prev.valid_to == DAY_MAX
        && prev.end_asserted_at.is_unknown()
        && new.valid_to != DAY_MAX
        && new.end_asserted_at.is_known()
        && new.valid_from == prev.valid_from
        && new.asserted_at == prev.asserted_at;
    if closes_open_end {
        return;
    }
    push(
        errors,
        "K13",
        tgt("edge", new.edge_id.get()),
        format!(
            "changing the time coordinates of an edge asserted {} ([{}, {}) ended {} to [{}, {}) asserted {} ended {}) is a correction and needs a correction note",
            prev.asserted_at,
            day(prev.valid_from),
            day(prev.valid_to),
            prev.end_asserted_at,
            day(new.valid_from),
            day(new.valid_to),
            new.asserted_at,
            new.end_asserted_at
        ),
    );
}

impl Validator<'_> {
    fn span(&mut self, owner: impl Fn() -> Value, what: impl std::fmt::Display, s: &Span) {
        let text = self
            .texts
            .get(&s.version_id)
            .or_else(|| self.i.older_texts.get(&s.version_id));
        if let Some(text) = text {
            check_span(&mut self.errors, owner, what, s, text);
        }
    }

    pub(crate) fn k4(&mut self) {
        let d = self.i.data;
        for v in &d.versions {
            let t = || tgt("version", v.version_id.get());
            let Some(text) = self.texts.get(&v.version_id) else {
                continue;
            };
            check_text(&mut self.errors, v, text);
            for s in &v.evidence {
                self.span(t, "evidence span", s);
            }
        }
        for p in &d.passages {
            let s = Span::new(p.version_id, p.byte_start, p.byte_len);
            self.span(
                || tgt("version", p.version_id.get()),
                format_args!("passage {}", p.seq),
                &s,
            );
        }
        for e in &d.edges {
            let t = || tgt("edge", e.edge_id.get());
            if let Some(s) = &e.evidence {
                self.span(t, "evidence span", s);
            }
            if let Some(s) = &e.target_span {
                self.span(t, "target span", s);
            }
        }
        for m in &d.mentions {
            self.span(
                || tgt("mention", m.mention_id.get()),
                "mention span",
                &m.span,
            );
        }
    }

    pub(crate) fn k5_k6(&mut self) {
        let d = self.i.data;
        let tx = self.i.tx;
        for s in &d.version_state {
            let t = || tgt("version", s.version_id.get());
            check_interval(&mut self.errors, t, s.valid_from, s.valid_to);
            check_version_assertion(&mut self.errors, s);
            if s.tx != tx {
                self.err(
                    "K6",
                    t(),
                    format!("state row tx {} is not the committing tx {tx}", s.tx),
                );
            }
        }
        for s in &d.edge_state {
            let t = || tgt("edge", s.edge_id.get());
            check_interval(&mut self.errors, t, s.valid_from, s.valid_to);
            if s.tx != tx {
                self.err(
                    "K6",
                    t(),
                    format!("state row tx {} is not the committing tx {tx}", s.tx),
                );
            }
        }
        let mut bad: Vec<(&str, u64, Tx)> = Vec::new();
        bad.extend(
            d.mention_state
                .iter()
                .filter(|s| s.tx != tx)
                .map(|s| ("mention", s.mention_id.get(), s.tx)),
        );
        bad.extend(
            d.node_state
                .iter()
                .filter(|s| s.tx != tx)
                .map(|s| ("node", u64::from(s.node_id.get()), s.tx)),
        );
        bad.extend(
            d.nodes
                .iter()
                .filter(|s| s.created_tx != tx)
                .map(|s| ("node", u64::from(s.node_id.get()), s.created_tx)),
        );
        bad.extend(
            d.versions
                .iter()
                .filter(|s| s.created_tx != tx)
                .map(|s| ("version", s.version_id.get(), s.created_tx)),
        );
        bad.extend(
            d.edges
                .iter()
                .filter(|s| s.created_tx != tx)
                .map(|s| ("edge", s.edge_id.get(), s.created_tx)),
        );
        bad.extend(
            d.mentions
                .iter()
                .filter(|s| s.created_tx != tx)
                .map(|s| ("mention", s.mention_id.get(), s.created_tx)),
        );
        bad.extend(
            d.reviews
                .iter()
                .filter(|s| s.tx != tx)
                .map(|s| ("review", s.review_id.get(), s.tx)),
        );
        bad.extend(
            d.acl_sets
                .iter()
                .filter(|s| s.created_tx != tx)
                .map(|s| ("acl_set", u64::from(s.acl_set_id.get()), s.created_tx)),
        );
        bad.extend(
            d.erasures
                .iter()
                .filter(|s| s.tx != tx)
                .map(|s| (s.target_type.as_str(), s.target_id, s.tx)),
        );
        for (what, id, t) in bad {
            self.err(
                "K6",
                tgt(what, id),
                format!("row tx {t} is not the committing tx {tx}"),
            );
        }
        for w in &d.withdrawals {
            if w.tx != tx {
                self.err(
                    "K6",
                    json!({"type": "batch", "id": w.batch_id}),
                    format!("withdrawal tx {} is not the committing tx {tx}", w.tx),
                );
            }
        }
    }

    /// K13 from the canonical rows alone: each state row of a pre-existing
    /// version or edge against its state at the head.
    pub(crate) fn k13(&mut self) {
        let i = self.i;
        for s in &i.data.version_state {
            if let Some(prev) = i.pre.version_state(s.version_id) {
                check_version_correction(&mut self.errors, &prev, s);
            }
        }
        for s in &i.data.edge_state {
            if let Some(prev) = i.pre.edge_state(s.edge_id) {
                check_edge_correction(&mut self.errors, &prev, s);
            }
        }
    }

    pub(crate) fn k14(&mut self) {
        for s in &self.i.data.edge_state {
            check_edge_assertion(&mut self.errors, s);
        }
    }
}
