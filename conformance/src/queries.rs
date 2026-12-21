//! Golden queries (spec 09 §9 part 2): requests against the golden
//! databases whose `result_sha256` is published in
//! `vectors/golden_queries.json`.

use serde::Deserialize as _;

use normadb_maint::check_exact_replay;
use normadb_query::{QueryRequest, QueryResponse, ReplayLevel, ReplayRequest, ReplayResponse};
use normadb_types::{ErrorCode, NormaError, Result, Tx};
use serde_json::{json, Value};

use crate::golden::{clinical, golden_vector, legal, reader, GoldenDb, GoldenKind};

/// One golden query.
#[derive(Clone, Debug)]
pub struct GoldenQuery {
    /// A stable name.
    pub name: &'static str,
    /// The database it runs against.
    pub db: GoldenKind,
    /// The caller's labels.
    pub labels: Vec<&'static str>,
    /// What the query exercises.
    pub covers: &'static str,
    /// The request.
    pub request: Value,
}

fn any_life() -> Value {
    json!(["proposed", "verified"])
}

fn q(
    name: &'static str,
    db: GoldenKind,
    labels: &[&'static str],
    covers: &'static str,
    request: Value,
) -> GoldenQuery {
    GoldenQuery {
        name,
        db,
        labels: labels.to_vec(),
        covers,
        request,
    }
}

/// Every golden query, in publication order.
#[must_use]
pub fn golden_queries() -> Vec<GoldenQuery> {
    use GoldenKind::{Clinical, Legal};
    let ld = Legal.dim();
    let cd = Clinical.dim();
    vec![
        q(
            "legal.hybrid",
            Legal,
            &[],
            "hybrid lexical + vector search with the default closure profile",
            json!({"query": {"text": "unlawful employment practice employer discriminate",
                             "vectors": {"default": golden_vector(1, ld)}},
                   "lifecycle": any_life()}),
        ),
        q(
            "legal.lexical_usc_citation",
            Legal,
            &[],
            "lexical only: an atomic U.S.C. citation token",
            json!({"query": {"text": "42 U.S.C. § 2000e-2(a)"}, "lifecycle": any_life(),
                   "closure": null}),
        ),
        q(
            "legal.vector_exact",
            Legal,
            &[],
            "vector only, exact mode (brute-force SQ8 scan)",
            json!({"query": {"vectors": {"default": golden_vector(14, ld)}},
                   "lifecycle": any_life(), "closure": null,
                   "retrieval": {"vector_mode": "exact", "top_k": 5}}),
        ),
        q(
            "legal.vector_auto",
            Legal,
            &[],
            "vector only, default (auto) mode",
            json!({"query": {"vectors": {"default": golden_vector(12, ld)}},
                   "lifecycle": any_life(), "closure": null, "retrieval": {"top_k": 5}}),
        ),
        q(
            "legal.as_of_before_amendment",
            Legal,
            &[],
            "bitemporal: valid time before the 1991 amendment sees version 1",
            json!({"query": {"text": "unlawful employment practice"}, "as_of": "1980-01-01",
                   "lifecycle": any_life(), "filter": {"nodes": [legal::S703]}}),
        ),
        q(
            "legal.as_of_after_amendment",
            Legal,
            &[],
            "bitemporal: valid time after the amendment sees version 2 and its verified amends edge",
            json!({"query": {"text": "disparate impact unlawful employment practice"},
                   "as_of": "2000-01-01", "lifecycle": any_life(),
                   "filter": {"nodes": [legal::S703]}}),
        ),
        q(
            "legal.past_commit",
            Legal,
            &[],
            "transaction time: a pinned earlier commit, before the amendment was ingested",
            json!({"tx": 4, "query": {"text": "unlawful employment practice"},
                   "as_of": "2000-01-01", "lifecycle": any_life(),
                   "filter": {"nodes": [legal::S703]}}),
        ),
        q(
            "legal.before_overruling",
            Legal,
            &[],
            "negative treatment: none before the 2010 overruling and the 2013 questioning",
            json!({"query": {"text": "hostile environment harassment"}, "as_of": "2005-01-01",
                   "lifecycle": any_life(), "filter": {"nodes": [legal::HOLDING]}}),
        ),
        q(
            "legal.after_overruling",
            Legal,
            &[],
            "negative treatment: verified overruling (255) before questioning (150)",
            json!({"query": {"text": "hostile environment harassment"}, "as_of": "2020-01-01",
                   "lifecycle": any_life(), "filter": {"nodes": [legal::HOLDING]}}),
        ),
        q(
            "legal.verified_only",
            Legal,
            &[],
            "lifecycle filter [verified]: only the doubly reviewed amended section",
            json!({"query": {"text": "harassment unlawful employment practice"},
                   "lifecycle": ["verified"]}),
        ),
        q(
            "legal.acl_public",
            Legal,
            &[],
            "ACL: a public reader does not see the sealed judgment",
            json!({"query": {"text": "harassment claim settlement employer"},
                   "lifecycle": any_life(), "closure": null}),
        ),
        q(
            "legal.acl_sealed",
            Legal,
            &["court:sealed"],
            "ACL: a reader holding court:sealed sees the sealed judgment",
            json!({"query": {"text": "harassment claim settlement employer"},
                   "lifecycle": any_life(), "closure": null}),
        ),
        q(
            "legal.ethical_wall",
            Legal,
            &["wall:firm-a"],
            "ACL deny: the ethical wall hides the memo and the exemption from firm A",
            json!({"query": {"text": "harassment claim employer exemption"},
                   "lifecycle": any_life(), "closure": null}),
        ),
        q(
            "legal.closure_definitions",
            Legal,
            &[],
            "2-hop closure: definitions (uses_term, defined_by) with target_span excerpt, \
             exceptions, pending amendments, implementing rules, interpreting holdings",
            json!({"query": {"text": "unlawful employment practice"}, "lifecycle": any_life(),
                   "filter": {"nodes": [legal::S703]}, "closure": {"profile": "default"}}),
        ),
        q(
            "legal.closure_statute_only",
            Legal,
            &[],
            "the statute_only closure profile",
            json!({"query": {"text": "unlawful employment practice"}, "lifecycle": any_life(),
                   "filter": {"nodes": [legal::S703]},
                   "closure": {"profile": "statute_only"}}),
        ),
        q(
            "legal.budget_truncation",
            Legal,
            &[],
            "budget: a 160-byte budget truncates the seed and omits closure context",
            json!({"query": {"text": "unlawful employment practice"}, "lifecycle": any_life(),
                   "filter": {"nodes": [legal::S703]}, "budget": {"max_bytes": 160}}),
        ),
        q(
            "legal.redirect",
            Legal,
            &[],
            "redirect: the duplicate URI resolves to the surviving section",
            json!({"query": {"text": "section 703 discrimination"}, "lifecycle": any_life(),
                   "filter": {"nodes": [legal::DUP]}, "closure": null,
                   "retrieval": {"collapse_variants": false}}),
        ),
        q(
            "legal.variant_collapse",
            Legal,
            &[],
            "variants: the French authentic text and its English translation collapse",
            json!({"query": {"text": "discrimination recruitment sex origin"},
                   "lifecycle": any_life(), "closure": null,
                   "filter": {"nodes": [legal::FR]}}),
        ),
        q(
            "legal.variant_expand",
            Legal,
            &[],
            "variants: collapse_variants = false returns both variants",
            json!({"query": {"text": "discrimination recruitment sex origin"},
                   "lifecycle": any_life(), "closure": null,
                   "filter": {"nodes": [legal::FR]},
                   "retrieval": {"collapse_variants": false}}),
        ),
        q(
            "legal.french",
            Legal,
            &[],
            "French stemming (fr_snowball_v1 via analyzer_by_variant)",
            json!({"query": {"text": "procédure de recrutement discriminatoire", "lang": "fr"},
                   "lifecycle": any_life(), "closure": null,
                   "retrieval": {"collapse_variants": false}}),
        ),
        q(
            "legal.arabic",
            Legal,
            &[],
            "Arabic: atomic article number and ar_light10_v1 stemming",
            json!({"query": {"text": "المادة 3 حق العمل للمواطنين", "lang": "ar"},
                   "lifecycle": any_life(), "closure": null,
                   "retrieval": {"collapse_variants": false}}),
        ),
        q(
            "legal.multi_block",
            Legal,
            &[],
            "multi-block text: a passage straddling the 64 KiB text block boundary",
            json!({"query": {"text": "conciliation persuasion respondent paragraph"},
                   "lifecycle": any_life(), "closure": null,
                   "filter": {"nodes": [legal::ENFORCE]},
                   "retrieval": {"passages_per_version": 3}}),
        ),
        q(
            "legal.min_tier",
            Legal,
            &[],
            "min_tier = reviewed: the patched regulation and the reviewed section",
            json!({"query": {"text": "harassment unlawful employment practice"}, "lifecycle": any_life(),
                   "min_tier": "reviewed", "closure": null}),
        ),
        q(
            "legal.facet_kind_filter",
            Legal,
            &[],
            "filters: kinds and facets",
            json!({"query": {"text": "harassment employer"}, "lifecycle": any_life(),
                   "closure": null,
                   "filter": {"kinds": ["judgment", "holding"], "facets": {"court": ["scotus"]}}}),
        ),
        q(
            "legal.tritemporal.amendment_no_cutoff",
            Legal,
            &[],
            "tritemporal (plan §6.1): without a cutoff the retroactive amendment asserted \
             2024-12-01 governs 2024-05-01",
            json!({"query": {"text": "whistleblower reprisal irregularity"},
                   "as_of": "2024-05-01", "lifecycle": any_life(), "closure": null,
                   "filter": {"nodes": [legal::RETRO]}}),
        ),
        q(
            "legal.tritemporal.amendment_cutoff",
            Legal,
            &[],
            "tritemporal (plan §6.1): with cutoff 2024-05-01 the original governs, \
             effective_to null",
            json!({"query": {"text": "whistleblower reprisal irregularity"},
                   "as_of": "2024-05-01", "assertion_cutoff": "2024-05-01",
                   "lifecycle": any_life(), "closure": null,
                   "filter": {"nodes": [legal::RETRO]}}),
        ),
        q(
            "legal.tritemporal.before_amendment",
            Legal,
            &[],
            "tritemporal (plan §6.1): at 2023-06-01 the original's effective_to is 2024-01-01",
            json!({"query": {"text": "whistleblower reprisal irregularity"},
                   "as_of": "2023-06-01", "lifecycle": any_life(), "closure": null,
                   "filter": {"nodes": [legal::RETRO]}}),
        ),
        q(
            "legal.tritemporal.suspended",
            Legal,
            &[],
            "void version (plan §6.2): the circular is suspended in 2017",
            json!({"query": {"text": "telework accommodation circular"},
                   "as_of": "2017-01-01", "lifecycle": any_life(), "closure": null,
                   "filter": {"nodes": [legal::SUSPENDED]}}),
        ),
        q(
            "legal.tritemporal.resumed",
            Legal,
            &[],
            "void version (plan §6.2): the circular resumes after the suspension window",
            json!({"query": {"text": "telework accommodation circular"},
                   "as_of": "2019-01-01", "lifecycle": any_life(), "closure": null,
                   "filter": {"nodes": [legal::SUSPENDED]}}),
        ),
        q(
            "legal.tritemporal.treatment_cutoff",
            Legal,
            &[],
            "edges under a cutoff (plan §6.6): at cutoff 2012-01-01 the 2013 questioning \
             is not yet asserted; the 2010 overruling is",
            json!({"query": {"text": "hostile environment harassment"}, "as_of": "2020-01-01",
                   "assertion_cutoff": "2012-01-01", "lifecycle": any_life(),
                   "filter": {"nodes": [legal::HOLDING]}}),
        ),
        q(
            "legal.tritemporal.treatment_before_overruling_asserted",
            Legal,
            &[],
            "edges under a cutoff (plan §6.6): at cutoff 2009-01-01 no treatment is asserted",
            json!({"query": {"text": "hostile environment harassment"}, "as_of": "2020-01-01",
                   "assertion_cutoff": "2009-01-01", "lifecycle": any_life(),
                   "filter": {"nodes": [legal::HOLDING]}}),
        ),
        q(
            "legal.tritemporal.undated_omitted",
            Legal,
            &[],
            "bounded cutoff with undated rows (plan §6.7): undated versions are excluded \
             and counted in omitted.undated_versions",
            json!({"query": {"text": "employer harassment unlawful employment practice"},
                   "assertion_cutoff": "2020-01-01", "lifecycle": any_life(),
                   "closure": null}),
        ),
        q(
            "legal.tritemporal.hidden_successor_public",
            Legal,
            &[],
            "hidden successor (plan §6.8): the public edition is superseded by a sealed \
             amendment; a public reader sees neither",
            json!({"query": {"text": "arbitration clause memorandum"}, "as_of": "2020-01-01",
                   "lifecycle": any_life(), "closure": null,
                   "filter": {"nodes": [legal::HIDDEN]}}),
        ),
        q(
            "legal.tritemporal.hidden_successor_sealed",
            Legal,
            &["court:sealed"],
            "hidden successor (plan §6.8): a reader holding court:sealed sees the amendment",
            json!({"query": {"text": "arbitration clause memorandum"}, "as_of": "2020-01-01",
                   "lifecycle": any_life(), "closure": null,
                   "filter": {"nodes": [legal::HIDDEN]}}),
        ),
        q(
            "clinical.boxed_warnings",
            Clinical,
            &[],
            "2-hop closure: boxed warnings and contraindications via about_substance",
            json!({"query": {"text": "INR dosing warfarin"}, "lifecycle": any_life(),
                   "filter": {"nodes": [clinical::DOSING]}}),
        ),
        q(
            "clinical.withdrawal",
            Clinical,
            &[],
            "negative treatment: a verified withdrawal by a safety communication",
            json!({"query": {"text": "dosing genotype"}, "lifecycle": any_life(),
                   "as_of": "2024-01-01", "filter": {"nodes": [clinical::DOSING]}}),
        ),
        q(
            "clinical.before_label_change",
            Clinical,
            &[],
            "bitemporal: the 2015 label (version 1), before the withdrawal",
            json!({"query": {"text": "usual initial dose"}, "lifecycle": any_life(),
                   "as_of": "2015-01-01", "filter": {"nodes": [clinical::DOSING]}}),
        ),
        q(
            "clinical.dose_atomic",
            Clinical,
            &[],
            "atomic dose pattern (remove_space): 5 mg matches 5mg",
            json!({"query": {"text": "5mg daily"}, "lifecycle": any_life(), "closure": null,
                   "retrieval": {"collapse_variants": false}}),
        ),
        q(
            "clinical.trial_id",
            Clinical,
            &[],
            "atomic trial identifier and a contradicted trial (severity 150)",
            json!({"query": {"text": "NCT00000002 catheter"}, "lifecycle": any_life(),
                   "closure": null}),
        ),
        q(
            "clinical.vector_exact",
            Clinical,
            &[],
            "vector only, exact mode",
            json!({"query": {"vectors": {"default": golden_vector(103, cd)}},
                   "lifecycle": any_life(), "closure": null,
                   "retrieval": {"vector_mode": "exact", "top_k": 4}}),
        ),
        q(
            "clinical.hybrid_guideline",
            Clinical,
            &[],
            "hybrid: the guideline with supporting evidence and its supersession",
            json!({"query": {"text": "atrial fibrillation anticoagulation recommendation",
                             "vectors": {"default": golden_vector(113, cd)}},
                   "lifecycle": any_life()}),
        ),
        q(
            "clinical.clinician_acl",
            Clinical,
            &["role:clinician"],
            "ACL: a clinician sees the paediatric section and the formulary rule",
            json!({"query": {"text": "warfarin dose mg"}, "lifecycle": any_life(),
                   "closure": null, "retrieval": {"top_k": 10}}),
        ),
        q(
            "clinical.student_wall",
            Clinical,
            &["role:clinician", "role:student"],
            "ACL deny: a clinician who is a student is denied the formulary rule",
            json!({"query": {"text": "warfarin dose mg"}, "lifecycle": any_life(),
                   "closure": null, "retrieval": {"top_k": 10}}),
        ),
        q(
            "clinical.french_label",
            Clinical,
            &[],
            "variants: the EU label in French and English",
            json!({"query": {"text": "posologie warfarine dose initiale"},
                   "lifecycle": any_life(), "closure": null,
                   "filter": {"scope": ["eu"]},
                   "retrieval": {"collapse_variants": false}}),
        ),
    ]
}

impl GoldenQuery {
    /// The parsed request.
    ///
    /// # Errors
    ///
    /// `invalid_request` when the request is not a valid `QueryRequest`.
    pub fn parsed(&self) -> Result<QueryRequest> {
        QueryRequest::deserialize(&self.request)
            .map_err(|e| NormaError::invalid_request(format!("{}: {e}", self.name)))
    }

    /// Runs the query against `db`.
    ///
    /// # Errors
    ///
    /// An invalid request or label, or any query error.
    pub async fn run(&self, db: &GoldenDb) -> Result<QueryResponse> {
        db.engine
            .query(&reader(&self.labels)?, &self.parsed()?)
            .await
    }

    /// Replays a response's token against `db`, expecting its hash.
    ///
    /// # Errors
    ///
    /// An invalid request or label, or any replay error (including a hash
    /// mismatch).
    pub async fn replay(&self, db: &GoldenDb, resp: &QueryResponse) -> Result<ReplayResponse> {
        let req = ReplayRequest {
            request: self.parsed()?,
            token: resp.pack.replay.token.clone(),
            labels: None,
            expect_result_sha256: Some(resp.pack.result_sha256),
        };
        db.engine.replay(&reader(&self.labels)?, &req).await
    }
}

/// The replay level a read at commit `tx` of `db` is served at: `Exact`
/// while the commit is exactly replayable, `Reconstructed` once a later
/// erasure or purge reaches content it holds (docs/semantics.md, D28).
///
/// # Errors
///
/// Any error of [`check_exact_replay`] but `replay_unavailable`.
pub async fn expected_level(db: &GoldenDb, tx: Tx) -> Result<ReplayLevel> {
    match check_exact_replay(&db.store, tx).await {
        Ok(()) => Ok(ReplayLevel::Exact),
        Err(e) if e.code() == ErrorCode::ReplayUnavailable => Ok(ReplayLevel::Reconstructed),
        Err(e) => Err(e),
    }
}

/// A short, human-readable digest of a response, published next to the
/// hash so that a mismatch is easy to diagnose.
#[must_use]
pub fn summarize(resp: &QueryResponse) -> Value {
    let p = &resp.pack;
    json!({
        "result_sha256": p.result_sha256.to_hex(),
        "tx": p.context.tx.get(),
        "items": p.items.iter().map(|i| json!({
            "uri": i.node.uri,
            "version_id": i.version.version_id.get(),
            "variant": i.version.variant,
            "asserted_at": i.version.asserted_at.as_day().map(|d| d.to_iso_string()),
            "effective": [i.version.effective_from.map(|d| d.to_iso_string()),
                          i.version.effective_to.map(|d| d.to_iso_string())],
            "final": i.scores.final_score,
            "treatment": i.treatment.iter().map(|t| json!([t.kind, t.severity])).collect::<Vec<_>>(),
            "closure": i.closure.iter().map(|c| &c.rule).collect::<Vec<_>>(),
            "reasons": i.reasons,
        })).collect::<Vec<_>>(),
        "attached": p.attached.iter().map(|a| &a.node.uri).collect::<Vec<_>>(),
        "omitted_items": p.omitted.items.len(),
        "omitted_closure": p.omitted.closure.len(),
        "omitted_undated_versions": p.omitted.undated_versions,
        "assertion_cutoff": p.context.assertion_cutoff.map(|d| d.to_iso_string()),
        "used_bytes": p.budget.used_bytes,
    })
}
