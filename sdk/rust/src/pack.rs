//! `EvidencePack`: the query response, the request that produced it, and
//! pure inspection and rendering helpers.

use std::fmt::Write as _;

use normadb_protocol::{
    AuditRecord, ExplainReport, Lifecycle, PassageOut, QueryRequest, Treatment, VersionId,
    VersionOut,
};

/// The answer of a query (spec 06 §8) with the request that produced it.
///
/// It dereferences to the wire pack, so `pack.items`, `pack.context` and
/// the other members read directly.
#[derive(Clone, Debug, PartialEq)]
pub struct EvidencePack {
    pack: normadb_protocol::EvidencePack,
    explain: Option<ExplainReport>,
    request: QueryRequest,
}

impl std::ops::Deref for EvidencePack {
    type Target = normadb_protocol::EvidencePack;

    #[inline]
    fn deref(&self) -> &Self::Target {
        &self.pack
    }
}

impl EvidencePack {
    /// A pack and the request that produced it.
    #[must_use]
    pub fn new(
        pack: normadb_protocol::EvidencePack,
        explain: Option<ExplainReport>,
        request: QueryRequest,
    ) -> Self {
        Self {
            pack,
            explain,
            request,
        }
    }

    /// The request that produced this pack, as sent.
    #[must_use]
    #[inline]
    pub fn request(&self) -> &QueryRequest {
        &self.request
    }

    /// The explain report, when the query asked for one. It is outside
    /// `result_sha256`.
    #[must_use]
    #[inline]
    pub fn explain(&self) -> Option<&ExplainReport> {
        self.explain.as_ref()
    }

    /// The wire pack.
    #[must_use]
    #[inline]
    pub fn into_inner(self) -> normadb_protocol::EvidencePack {
        self.pack
    }

    /// What to store to prove later what the database returned (spec 06
    /// §9): the request with `tx` and `as_of` pinned to the resolved
    /// values, the replay token and the result hash. Replay it with
    /// `db.replay(&record)`.
    #[must_use]
    pub fn audit_record(&self) -> AuditRecord {
        AuditRecord::new(&self.pack, &self.request)
    }

    /// Whether some item or attached entry carries a negative treatment.
    #[must_use]
    pub fn has_warnings(&self) -> bool {
        self.pack.items.iter().any(|i| !i.treatment.is_empty())
            || self.pack.attached.iter().any(|a| !a.treatment.is_empty())
    }

    /// Whether ranked items, closure context or undated versions were left
    /// out.
    #[must_use]
    pub fn has_omissions(&self) -> bool {
        let o = &self.pack.omitted;
        !o.items.is_empty() || !o.closure.is_empty() || o.undated_versions > 0
    }

    /// Whether some item or attached entry needs verification.
    #[must_use]
    pub fn needs_verification(&self) -> bool {
        self.pack.items.iter().any(|i| i.verification_required)
            || self.pack.attached.iter().any(|a| a.verification_required)
    }

    /// Whether the pack holds node `uri` (as an item or attached entry),
    /// and when `version_id` is given, that version of it.
    #[must_use]
    pub fn contains(&self, uri: &str, version_id: Option<VersionId>) -> bool {
        let hit = |node_uri: &str, version: &VersionOut| {
            node_uri == uri && version_id.is_none_or(|v| v == version.version_id)
        };
        self.pack.items.iter().any(|i| hit(&i.node.uri, &i.version))
            || self
                .pack
                .attached
                .iter()
                .any(|a| hit(&a.node.uri, &a.version))
    }

    /// The pack as prompt context: the resolved read context, then each
    /// item and attached entry with its citation, intervals, negative
    /// treatments, verification tags and passages, then what was omitted.
    /// Lines are joined with `\n`, without a trailing newline.
    #[must_use]
    pub fn format_context(&self) -> String {
        let p = &self.pack;
        let c = &p.context;
        let mut blocks = Vec::with_capacity(p.items.len() + p.attached.len() + 2);
        blocks.push(format!(
            "NormaDB evidence | tx {} | as_of {} | assertion_cutoff {} | pack {}@{}",
            c.tx,
            or(Some(c.as_of.as_str()), "now"),
            or(c.assertion_cutoff.as_deref(), "none"),
            c.pack.id,
            c.pack.version,
        ));
        for item in &p.items {
            let mut passages: Vec<&PassageOut> = item.passages.iter().collect();
            passages.sort_by_key(|x| x.seq);
            let mut b = String::new();
            entry(
                &mut b,
                &item.rank.to_string(),
                &item.node.uri,
                &item.version,
                &item.treatment,
                item.verification_required.then_some(&item.reasons),
                item.restricted_context_omitted,
            );
            for passage in passages {
                quote(&mut b, &passage.text, passage.truncated);
            }
            blocks.push(b);
        }
        for (n, a) in p.attached.iter().enumerate() {
            let mut b = String::new();
            entry(
                &mut b,
                &format!("A{}", n + 1),
                &a.node.uri,
                &a.version,
                &a.treatment,
                a.verification_required.then_some(&a.reasons),
                false,
            );
            quote(&mut b, &a.excerpt.text, a.excerpt.truncated);
            blocks.push(b);
        }
        if self.has_omissions() {
            let o = &p.omitted;
            let mut b = format!(
                "OMITTED: {} ranked, {} closure, {} undated",
                o.items.len(),
                o.closure.len(),
                o.undated_versions
            );
            for cl in o.closure.iter().filter(|cl| cl.required) {
                let _infallible = write!(b, "\n- {}: {}", cl.uri, cl.reason);
            }
            blocks.push(b);
        }
        blocks.join("\n\n")
    }
}

fn or<'a>(v: Option<&'a str>, missing: &'a str) -> &'a str {
    match v {
        Some(s) if !s.is_empty() => s,
        _ => missing,
    }
}

fn lifecycle(l: Lifecycle) -> &'static str {
    match l {
        Lifecycle::Proposed => "proposed",
        Lifecycle::Verified => "verified",
        Lifecycle::Rejected => "rejected",
        Lifecycle::Retracted => "retracted",
    }
}

/// The header lines of one item or attached entry, without its passages.
fn entry(
    b: &mut String,
    label: &str,
    uri: &str,
    v: &VersionOut,
    treatment: &[Treatment],
    verification: Option<&Vec<String>>,
    restricted: bool,
) {
    let _infallible = write!(
        b,
        "[{label}] {uri} | version {} | {} | valid {}..{} | effective {}..{} | tier {} | {}",
        v.version_id,
        v.variant,
        or(v.valid_from.as_deref(), "-"),
        or(v.valid_to.as_deref(), "open"),
        or(v.effective_from.as_deref(), "-"),
        or(v.effective_to.as_deref(), "open"),
        or(v.tier.as_deref(), "-"),
        lifecycle(v.lifecycle),
    );
    let _infallible = write!(b, "\nsource: {}", v.source.uri);
    if let Some(loc) = v.source.locator.as_deref() {
        let _infallible = write!(b, " ({loc})");
    }
    for t in treatment {
        let _infallible = write!(
            b,
            "\nWARNING: {} by {} ({}, {})",
            t.category, t.from.uri, t.kind, t.severity
        );
    }
    if let Some(reasons) = verification {
        let joined = reasons.join("; ");
        let _infallible = write!(b, "\nVERIFICATION REQUIRED: {}", or(Some(&joined), "-"));
    }
    if restricted {
        b.push_str("\nNOTE: restricted context omitted");
    }
}

/// `text` with every line prefixed `> `, and `> [truncated]` after it
/// when the budget cut it.
fn quote(b: &mut String, text: &str, truncated: bool) {
    for line in text.split('\n') {
        b.push_str("\n> ");
        b.push_str(line);
    }
    if truncated {
        b.push_str("\n> [truncated]");
    }
}
