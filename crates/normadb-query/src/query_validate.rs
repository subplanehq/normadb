//! Query validation.

use normadb_types::{NormaError, Result};

use crate::types::QueryRequest;

const MAX_TOP_K: u32 = 100;
const MAX_CANDIDATES: u32 = 2_000;

pub(crate) fn validate_query(req: &QueryRequest) -> Result<()> {
    let given = |t: &Option<String>| t.as_deref().is_some_and(|t| !t.is_empty());
    if !given(&req.query.text) && !given(&req.query.phrase) && req.query.vectors.is_empty() {
        return Err(NormaError::invalid_request(
            "a query needs query.text, query.phrase or query.vectors",
        ));
    }
    let r = &req.retrieval;
    if r.top_k == 0 || r.top_k > MAX_TOP_K {
        return Err(NormaError::invalid_request(format!(
            "retrieval.top_k must be 1 to {MAX_TOP_K}"
        )));
    }
    if r.candidates < r.top_k || r.candidates > MAX_CANDIDATES {
        return Err(NormaError::invalid_request(format!(
            "retrieval.candidates must be top_k to {MAX_CANDIDATES}"
        )));
    }
    if r.passages_per_version == 0 {
        return Err(NormaError::invalid_request(
            "retrieval.passages_per_version must be at least 1",
        ));
    }
    if r.nprobe == Some(0) {
        return Err(NormaError::invalid_request(
            "retrieval.nprobe must be at least 1",
        ));
    }
    Ok(())
}
