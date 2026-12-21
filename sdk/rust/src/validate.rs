//! Local checks shared by the write builders and the reads: days, spans,
//! correction notes (K13), edge end bounds (K14), and the read refusals
//! every SDK makes before sending, each naming the wire member at fault.

use normadb_protocol::{
    AttrSelection, ErrorDetail, LookupRequest, PatchField, QueryRequest, ReadParams, ScanMode,
    ScanOrder, ScanRequest, ScanTarget, StatePatchSet, TraverseRequest, MAX_INCLUDE_ATTR_KEYS,
    MAX_SCAN_TEXT_BYTES,
};

use crate::error::{problem, NormaError, Result};
use crate::spans::validate_span_bytes;

/// Whether `s` is a `YYYY-MM-DD` day.
#[must_use]
pub(crate) fn is_day(s: &str) -> bool {
    let Ok([y0, y1, y2, y3, b'-', m0, m1, b'-', d0, d1]) = <[u8; 10]>::try_from(s.as_bytes())
    else {
        return false;
    };
    if ![y0, y1, y2, y3, m0, m1, d0, d1]
        .iter()
        .all(u8::is_ascii_digit)
    {
        return false;
    }
    let two_ascii_digits = |hi: u8, lo: u8| (hi - b'0') * 10 + (lo - b'0');
    (1..=12).contains(&two_ascii_digits(m0, m1)) && (1..=31).contains(&two_ascii_digits(d0, d1))
}

const MAX_TOP_K: u32 = 100;
const MAX_PAGE: u32 = 1_000;
const MAX_ENDPOINT_URIS: usize = 100;

/// `invalid_request` naming `param` unless `ok`.
fn ensure(ok: bool, param: &str, message: &str) -> Result<()> {
    if ok {
        Ok(())
    } else {
        Err(NormaError::invalid(message).at_param(param))
    }
}

fn check_day(param: &str, v: Option<&str>) -> Result<()> {
    ensure(
        v.is_none_or(is_day),
        param,
        &format!("{param} must be a YYYY-MM-DD day"),
    )
}

fn in_range(v: Option<u32>, max: u32) -> bool {
    v.is_none_or(|n| (1..=max).contains(&n))
}

/// Checks a read's context days locally (spec 08 §5).
pub(crate) fn check_read(read: &ReadParams) -> Result<()> {
    check_day("as_of", read.as_of.as_deref())?;
    check_day("assertion_cutoff", read.assertion_cutoff.as_deref())
}

fn check_attrs(sel: &AttrSelection) -> Result<()> {
    ensure(
        !matches!(sel, AttrSelection::Keys(k) if k.len() > MAX_INCLUDE_ATTR_KEYS),
        "include_attrs",
        "include_attrs takes at most 100 keys",
    )
}

/// Checks a query locally: text, a phrase or a vector (text and phrase
/// exclusive), and `retrieval.top_k`.
pub(crate) fn check_query(req: &QueryRequest) -> Result<()> {
    check_read(&req.read)?;
    let given = |t: &Option<String>| t.as_deref().is_some_and(|t| !t.is_empty());
    let (has_text, has_phrase) = (given(&req.query.text), given(&req.query.phrase));
    ensure(
        !(has_text && has_phrase),
        "query.phrase",
        "give text or phrase, not both",
    )?;
    ensure(
        has_text || has_phrase || !req.query.vectors.is_empty(),
        "query.text",
        "a query needs text, a phrase or a vector",
    )?;
    ensure(
        in_range(req.retrieval.as_ref().and_then(|r| r.top_k), MAX_TOP_K),
        "retrieval.top_k",
        "retrieval.top_k must be 1 to 100",
    )?;
    check_attrs(&req.projection.include_attrs)
}

/// Checks a lookup locally: at least one URI or node ID.
pub(crate) fn check_lookup(req: &LookupRequest) -> Result<()> {
    check_read(&req.read)?;
    ensure(
        !req.uris.is_empty() || !req.node_ids.is_empty(),
        "uris",
        "a lookup needs at least one URI or node ID",
    )?;
    check_attrs(&req.projection.include_attrs)
}

/// Checks a traverse locally: its page `limit`.
pub(crate) fn check_traverse(req: &TraverseRequest) -> Result<()> {
    check_read(&req.read)?;
    ensure(
        in_range(req.limit, MAX_PAGE),
        "limit",
        "limit must be 1 to 1000",
    )?;
    ensure(
        !req.projection.include_facets,
        "include_facets",
        "edges have no facets; include_facets applies to versions only",
    )?;
    ensure(
        req.budget.as_ref().and_then(|b| b.max_bytes) != Some(0),
        "budget.max_bytes",
        "budget.max_bytes must be at least 1",
    )?;
    check_attrs(&req.projection.include_attrs)
}

/// Checks a scan locally: page, mode, bounds, budgets and the members
/// that only some targets take.
pub(crate) fn check_scan(req: &ScanRequest) -> Result<()> {
    check_read(&req.read)?;
    ensure(
        in_range(req.page.as_ref().and_then(|p| p.limit), MAX_PAGE),
        "page.limit",
        "page.limit must be 1 to 1000",
    )?;
    let timeline = req.mode == Some(ScanMode::Timeline);
    ensure(
        timeline || (!req.include_superseded && req.window.is_none()),
        "mode",
        "window and include_superseded need mode timeline",
    )?;
    if let Some(w) = &req.window {
        check_day("window.from", w.from.as_deref())?;
        check_day("window.to", w.to.as_deref())?;
        if let (Some(from), Some(to)) = (&w.from, &w.to) {
            ensure(from < to, "window", "window.from must be before window.to")?;
        }
    }
    if let Some(r) = &req.valid_from {
        check_day("valid_from.gte", r.gte.as_deref())?;
        check_day("valid_from.gt", r.gt.as_deref())?;
        check_day("valid_from.lte", r.lte.as_deref())?;
        check_day("valid_from.lt", r.lt.as_deref())?;
        ensure(
            !((r.gte.is_some() && r.gt.is_some()) || (r.lte.is_some() && r.lt.is_some())),
            "valid_from",
            "valid_from takes one lower and one upper bound",
        )?;
    }
    ensure(
        in_range(
            req.text.as_ref().map(|t| t.max_bytes_per_row.get()),
            MAX_SCAN_TEXT_BYTES,
        ),
        "text.max_bytes_per_row",
        "text.max_bytes_per_row must be 1 to 65536",
    )?;
    ensure(
        req.budget.as_ref().and_then(|b| b.max_bytes) != Some(0),
        "budget.max_bytes",
        "budget.max_bytes must be at least 1",
    )?;
    let target = req.target.unwrap_or_default();
    ensure(
        target == ScanTarget::Versions
            || (!req.include_superseded
                && req.text.is_none()
                && req.order.unwrap_or_default() == ScanOrder::ValidFromAsc
                && !req.projection.include_facets),
        "target",
        "include_superseded, text, order and include_facets apply to target versions only",
    )?;
    ensure(
        target != ScanTarget::Mentions
            || (!timeline && req.valid_from.is_none() && req.projection.is_default()),
        "target",
        "target mentions takes mode in_force, no valid_from and no include_* projection",
    )?;
    check_attrs(&req.projection.include_attrs)?;
    if let Some(f) = &req.filter {
        let endpoints = f.src_uri.is_some()
            || !f.src_uris.is_empty()
            || f.src_uri_prefix.is_some()
            || f.dst_uri.is_some()
            || !f.dst_uris.is_empty()
            || f.dst_uri_prefix.is_some();
        ensure(
            !endpoints || target == ScanTarget::Edges,
            "filter",
            "filter.src_uri(s), filter.dst_uri(s) and their _prefix forms need target edges",
        )?;
        for (one, many, prefix, param, prefix_param) in [
            (
                &f.src_uri,
                &f.src_uris,
                &f.src_uri_prefix,
                "filter.src_uris",
                "filter.src_uri_prefix",
            ),
            (
                &f.dst_uri,
                &f.dst_uris,
                &f.dst_uri_prefix,
                "filter.dst_uris",
                "filter.dst_uri_prefix",
            ),
        ] {
            ensure(
                many.len() <= MAX_ENDPOINT_URIS,
                param,
                "an endpoint list takes at most 100 URIs",
            )?;
            let forms = usize::from(one.is_some())
                + usize::from(!many.is_empty())
                + usize::from(prefix.is_some());
            ensure(
                forms <= 1,
                if prefix.is_some() {
                    prefix_param
                } else {
                    param
                },
                "give one endpoint URI, a list or a prefix, not more",
            )?;
            ensure(
                prefix.as_deref().is_none_or(|p| !p.is_empty()),
                prefix_param,
                "an endpoint URI prefix must not be empty",
            )?;
        }
    }
    Ok(())
}

/// The problems found by one check, each naming its rule.
#[derive(Default)]
pub(crate) struct Problems(Vec<ErrorDetail>);

impl Problems {
    pub(crate) fn push(&mut self, rule: &str, message: String) {
        self.0.push(problem(rule, message));
    }

    pub(crate) fn require(&mut self, ok: bool, at: &str, what: &str) {
        if !ok {
            self.push("required", format!("{at}: {what} is required"));
        }
    }

    pub(crate) fn day(&mut self, at: &str, key: &str, v: Option<&str>) {
        if let Some(d) = v {
            if !is_day(d) {
                self.push("day", format!("{at}.{key} {d:?} must be a YYYY-MM-DD day"));
            }
        }
    }

    /// K4: the span lies inside `text` on UTF-8 character boundaries.
    pub(crate) fn span(&mut self, at: &str, text: &[u8], byte_start: u32, byte_len: u32) {
        if let Err(e) = validate_span_bytes(text, byte_start, byte_len) {
            self.push("K4", format!("{at}: {e}"));
        }
    }

    /// K13 and K14 on a state patch of a version or (`is_edge`) an edge.
    pub(crate) fn patch(
        &mut self,
        at: &str,
        set: &StatePatchSet,
        correction: Option<&str>,
        is_edge: bool,
    ) {
        self.day(
            at,
            "set.valid_from",
            set.valid_from.as_set().map(String::as_str),
        );
        self.day(
            at,
            "set.valid_to",
            set.valid_to.as_set().map(String::as_str),
        );
        self.day(
            at,
            "set.asserted_at",
            set.asserted_at.as_set().map(String::as_str),
        );
        let end = set.end_asserted_at.as_set().map(String::as_str);
        self.day(at, "set.end_asserted_at", end);
        if !set.end_asserted_at.is_unset() && !is_edge {
            self.push(
                "K14",
                format!("{at}.set: end_asserted_at is for edges only"),
            );
        }
        if end.is_some() && matches!(set.valid_to, PatchField::Null) {
            self.push(
                "K14",
                format!("{at}.set: end_asserted_at needs a finite valid_to"),
            );
        }
        if let (Some(end), Some(a)) = (end, set.asserted_at.as_set()) {
            if is_day(end) && is_day(a) && end < a.as_str() {
                self.push(
                    "K14",
                    format!("{at}.set: end_asserted_at is before asserted_at"),
                );
            }
        }
        if correction.is_some_and(|c| c.trim().is_empty()) {
            self.push("K13", format!("{at}: correction must be a non-empty note"));
        }
    }

    pub(crate) fn extend(&mut self, other: Self) {
        self.0.extend(other.0);
    }

    pub(crate) fn finish(self, what: &str) -> Result<()> {
        if self.0.is_empty() {
            Ok(())
        } else {
            Err(NormaError::local(what, self.0))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn days() {
        assert!(is_day("2024-02-29"));
        for bad in [
            "2024-13-01",
            "2024-00-10",
            "2024-01-32",
            "24-01-01",
            "2024/01/01",
            "",
        ] {
            assert!(!is_day(bad), "{bad}");
        }
    }
}
