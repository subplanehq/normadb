//! Scan request validation and hashes.

use normadb_types::jcs::jcs_sha256;
use normadb_types::{Day, NormaError, Result, Sha256};
use serde_json::{json, Value};

use crate::types::{
    ScanMode, ScanRequest, ScanResponse, DEFAULT_SCAN_MAX_BYTES, DEFAULT_SCAN_PAGE, MAX_SCAN_PAGE,
    MAX_SCAN_TEXT_BYTES,
};
use crate::view::View;

use super::Limits;

pub(super) fn validate(req: &ScanRequest) -> Result<Limits> {
    let limit = req.page.limit.unwrap_or(DEFAULT_SCAN_PAGE);
    if limit == 0 || limit > MAX_SCAN_PAGE {
        return Err(NormaError::invalid_request(format!(
            "page.limit must be 1 to {MAX_SCAN_PAGE}"
        )));
    }
    if req.mode == ScanMode::InForce {
        if req.include_superseded {
            return Err(NormaError::invalid_request(
                "include_superseded needs mode timeline",
            ));
        }
        if req.window.is_some() {
            return Err(NormaError::invalid_request("window needs mode timeline"));
        }
    }
    let sentinel = |d: Option<Day>| d.is_some_and(Day::is_sentinel);
    if let Some(w) = req.window {
        if sentinel(w.from) || sentinel(w.to) {
            return Err(NormaError::invalid_request("window days must be real days"));
        }
        if let (Some(f), Some(t)) = (w.from, w.to) {
            if f >= t {
                return Err(NormaError::invalid_request(
                    "window.from must be before window.to",
                ));
            }
        }
    }
    if let Some(r) = req.valid_from {
        if sentinel(r.gte) || sentinel(r.gt) || sentinel(r.lte) || sentinel(r.lt) {
            return Err(NormaError::invalid_request(
                "valid_from bounds must be real days",
            ));
        }
        if r.gte.is_some() && r.gt.is_some() {
            return Err(NormaError::invalid_request(
                "valid_from takes gte or gt, not both",
            ));
        }
        if r.lte.is_some() && r.lt.is_some() {
            return Err(NormaError::invalid_request(
                "valid_from takes lte or lt, not both",
            ));
        }
    }
    let text = match req.text {
        None => None,
        Some(t) => {
            let m = t.max_bytes_per_row.get();
            if m == 0 || m > MAX_SCAN_TEXT_BYTES {
                return Err(NormaError::invalid_request(format!(
                    "text.max_bytes_per_row must be 1 to {MAX_SCAN_TEXT_BYTES}"
                )));
            }
            Some(m)
        }
    };
    let max_bytes = req.budget.max_bytes.unwrap_or(DEFAULT_SCAN_MAX_BYTES);
    if max_bytes == 0 {
        return Err(NormaError::invalid_request(
            "budget.max_bytes must be at least 1",
        ));
    }
    Ok(Limits {
        limit,
        text,
        max_bytes,
    })
}

fn iso(d: Day) -> Value {
    d.to_iso_string().map_or(Value::Null, Value::String)
}

pub(super) fn scan_request_sha256(
    req: &ScanRequest,
    view: &View,
    limits: &Limits,
) -> Result<Sha256> {
    let ctx = &view.ctx;
    let mut v = json!({
        "tx": ctx.tx.get(),
        "as_of": iso(ctx.as_of),
        "assertion_cutoff": ctx.assertion_cutoff.map_or(Value::Null, iso),
        "lifecycle": ctx.lifecycle_list(),
        "min_tier": ctx.min_tier,
        "overlay": req.overlay,
        "mode": req.mode,
        "window": req.window,
        "valid_from": req.valid_from,
        "include_superseded": req.include_superseded,
        "order": req.order,
        "filter": req.filter,
        "page": { "limit": limits.limit },
        "count": req.count,
        "text": limits.text.map(|m| json!({ "max_bytes_per_row": m })),
        "budget": { "max_bytes": limits.max_bytes },
    });
    if !req.target.is_versions() {
        if let Value::Object(m) = &mut v {
            m.insert("target".to_owned(), json!(req.target));
        }
    }
    if !req.projection.is_default() {
        let projection = serde_json::to_value(&req.projection)
            .map_err(|e| NormaError::corrupt(format!("serialising the projection: {e}")))?;
        if let Value::Object(m) = &mut v {
            if let Value::Object(p) = projection {
                m.extend(p);
            }
        }
    }
    jcs_sha256(&v)
}

pub(super) fn scan_result_sha256(resp: &ScanResponse) -> Result<Sha256> {
    let mut v = serde_json::to_value(resp)
        .map_err(|e| NormaError::corrupt(format!("serialising the scan response: {e}")))?;
    if let Value::Object(m) = &mut v {
        m.remove("result_sha256");
    }
    jcs_sha256(&v)
}
