//! Generates a JSON Schema for every wire type from its Rust definition and
//! checks the published schemas in `schemas/` against them structurally:
//! the same properties, the required fields each side relies on, and
//! compatible types and enum values in the direction the type travels.
#![expect(
    clippy::expect_used,
    reason = "test harness: a failed step must abort the test"
)]

mod compare;

use std::collections::{BTreeMap, BTreeSet};

use normadb_protocol as p;
use schemars::generate::{Contract, SchemaSettings};
use schemars::JsonSchema;
use serde_json::Value;

use compare::{Comparer, Difference, Dir, Docs, Loc};

const PUBLISHED: [&str; 9] = [
    "batch-input",
    "database-admin",
    "draft",
    "error",
    "evidence-pack",
    "manifest",
    "mutate-request",
    "query-request",
    "sync-request",
];

struct Generated {
    name: &'static str,
    dir: Dir,
    schema: Value,
}

fn generate<T: JsonSchema>(name: &'static str, dir: Dir) -> Generated {
    let settings = SchemaSettings::draft2020_12().with(|s| {
        s.contract = match dir {
            Dir::Send => Contract::Serialize,
            Dir::Receive => Contract::Deserialize,
        };
    });
    let schema = serde_json::to_value(settings.into_generator().into_root_schema_for::<T>())
        .expect("schema serializes");
    Generated { name, dir, schema }
}

macro_rules! contract {
    ($($file:literal $ptr:literal => $ty:ident $dir:ident,)*) => {
        vec![$(($file, $ptr, generate::<p::$ty>(stringify!($ty), Dir::$dir)),)*]
    };
}

fn contracts() -> Vec<(&'static str, &'static str, Generated)> {
    contract! {
        "batch-input" "/$defs/item_ref" => ItemRef Send,
        "batch-input" "/$defs/target_id" => TargetId Send,
        "batch-input" "/$defs/target_ref" => TargetRef Send,
        "batch-input" "/$defs/span" => InputSpan Send,
        "batch-input" "/$defs/acl" => InputAcl Send,
        "batch-input" "/$defs/edge_state" => InputState Send,
        "batch-input" "/$defs/source" => Source Send,
        "batch-input" "/$defs/open_batch" => OpenBatchRequest Send,
        "batch-input" "/$defs/nodes" => InputNode Send,
        "batch-input" "/$defs/versions" => InputVersion Send,
        "batch-input" "/$defs/passages" => InputPassage Send,
        "batch-input" "/$defs/vectors" => InputVector Send,
        "batch-input" "/$defs/edges" => InputEdge Send,
        "batch-input" "/$defs/mentions" => InputMention Send,
        "batch-input" "/$defs/state_changes" => InputStateChange Send,
        "batch-input" "/$defs/reviews" => InputReview Send,
        "batch-input" "/$defs/resolutions" => InputResolution Send,
        "batch-input" "/$defs/redirects" => InputRedirect Send,
        "batch-input" "/$defs/erasures" => InputErasure Send,
        "batch-input" "/$defs/batch_status" => BatchStatus Receive,
        "database-admin" "/$defs/pack" => PackEcho Receive,
        "database-admin" "/$defs/create_request" => CreateDatabaseRequest Send,
        "database-admin" "/$defs/create_response" => DatabaseCreated Receive,
        "database-admin" "/$defs/list_entry" => DatabaseEntry Receive,
        "database-admin" "/$defs/list_response" => DatabaseList Receive,
        "database-admin" "/$defs/get_response" => DatabaseInfo Receive,
        "database-admin" "/$defs/delete_response" => DatabaseDeleted Receive,
        "database-admin" "/$defs/mount_request" => MountDatabaseRequest Send,
        "database-admin" "/$defs/mount_response" => DatabaseMounted Receive,
        "database-admin" "/$defs/unmount_response" => DatabaseUnmounted Receive,
        "draft" "" => Draft Receive,
        "draft" "/$defs/acl" => InputAcl Send,
        "draft" "/$defs/create" => CreateDraftRequest Send,
        "draft" "/$defs/save" => SaveDraftRequest Send,
        "draft" "/$defs/summary" => DraftCreated Receive,
        "draft" "/$defs/summary" => DraftSummary Receive,
        "error" "/$defs/detail" => ErrorDetail Receive,
        "error" "/$defs/body" => ErrorBody Receive,
        "evidence-pack" "" => QueryResult Receive,
        "evidence-pack" "" => ReplayResponse Receive,
        "evidence-pack" "/$defs/source" => Source Receive,
        "evidence-pack" "/$defs/span" => Span Receive,
        "evidence-pack" "/$defs/local_span" => LocalSpan Receive,
        "evidence-pack" "/$defs/node" => NodeOut Receive,
        "evidence-pack" "/$defs/version_review" => VersionReviewOut Receive,
        "evidence-pack" "/$defs/version" => VersionOut Receive,
        "evidence-pack" "/$defs/version" => LookupCurrentVersion Receive,
        "evidence-pack" "/$defs/scores" => ScoresOut Receive,
        "evidence-pack" "/$defs/excerpt" => ExcerptOut Receive,
        "evidence-pack" "/$defs/treatment" => Treatment Receive,
        "evidence-pack" "/$defs/item" => EvidenceItem Receive,
        "evidence-pack" "/$defs/attached" => AttachedItem Receive,
        "evidence-pack" "/$defs/explain" => ExplainReport Receive,
        "evidence-pack" "/$defs/scan_version" => ScanVersionOut Receive,
        "evidence-pack" "/$defs/scan_row" => ScanRow Receive,
        "evidence-pack" "/$defs/scan_edge_row" => ScanEdgeRow Receive,
        "evidence-pack" "/$defs/scan_mention_row" => ScanMentionRow Receive,
        "evidence-pack" "/$defs/scan_response" => ScanResponse Receive,
        "mutate-request" "" => MutateRequest Send,
        "mutate-request" "/$defs/inline_passage" => InlinePassage Send,
        "mutate-request" "/$defs/version" => MutateVersion Send,
        "mutate-request" "/$defs/state_change" => MutateStateChange Send,
        "mutate-request" "/$defs/create_version" => CreateVersionRequest Send,
        "mutate-request" "/$defs/state_patch" => StatePatchRequest Send,
        "mutate-request" "/$defs/retract" => RetractRequest Send,
        "mutate-request" "/$defs/outcome" => MutationOutcome Receive,
        "query-request" "" => QueryRequest Send,
        "query-request" "/$defs/query" => QueryInput Send,
        "query-request" "/$defs/filter" => QueryFilter Send,
        "query-request" "/$defs/retrieval" => RetrievalConfig Send,
        "query-request" "/$defs/closure" => ClosureRef Send,
        "query-request" "/$defs/budget" => BudgetConfig Send,
        "query-request" "/$defs/lookup_request" => LookupRequest Send,
        "query-request" "/$defs/text_request" => TextRequest Send,
        "query-request" "/$defs/traverse_request" => TraverseRequest Send,
        "query-request" "/$defs/scan_request" => ScanRequest Send,
        "query-request" "/$defs/replay_request" => ReplayRequest Send,
        "sync-request" "" => SyncRequest Send,
        "sync-request" "/$defs/passage" => SyncPassage Send,
        "sync-request" "/$defs/sync_item" => SyncItem Send,
        "sync-request" "/$defs/sync_edge" => SyncEdge Send,
        "sync-request" "/$defs/scope_filter" => SyncScopeFilter Send,
        "sync-request" "/$defs/missing_policy" => MissingPolicy Send,
        "sync-request" "/$defs/counts" => SyncCounts Receive,
        "sync-request" "/$defs/state_hash" => StateHashEntry Receive,
        "sync-request" "/$defs/sync_outcome" => SyncOutcome Receive,
    }
}

fn published() -> BTreeMap<String, Value> {
    PUBLISHED
        .iter()
        .map(|name| {
            let path = format!(
                "{}/../../schemas/{name}.schema.json",
                env!("CARGO_MANIFEST_DIR")
            );
            let text = std::fs::read_to_string(&path).expect("schema file reads");
            (
                format!("urn:normadb:schema:v1:{name}"),
                serde_json::from_str(&text).expect("schema file parses"),
            )
        })
        .collect()
}

/// Differences the protocol types knowingly keep from the published
/// schemas: the published location, the exact difference and why.
const KNOWN: &[(&str, &str, &str)] = &[
    (
        "batch-input#/$defs/state",
        r#"properties differ: only generated ["end_asserted_at"], only published []"#,
        "InputState serves version and edge rows; end_asserted_at belongs to edge_state only",
    ),
    (
        "batch-input#/$defs/target_id/properties/type",
        r#"the SDK sends ["\"node\"", "\"node_attrs\""], outside the other side's enum"#,
        "TargetType is shared with erasure targets; reviews and state changes take version, edge or mention",
    ),
    (
        "batch-input#/$defs/target_ref",
        r#"generated alternative {id,ref,type} has no published counterpart"#,
        "TargetRef keeps id and ref optional; the wire takes exactly one of them",
    ),
    (
        "batch-input#/$defs/target_ref",
        r#"published alternative {id,type} has no generated counterpart"#,
        "TargetRef keeps id and ref optional; the wire takes exactly one of them",
    ),
    (
        "batch-input#/$defs/target_ref",
        r#"published alternative {ref,type} has no generated counterpart"#,
        "TargetRef keeps id and ref optional; the wire takes exactly one of them",
    ),
    (
        "draft#/$defs/summary",
        r#"properties differ: only generated [], only published ["acl"]"#,
        "DraftCreated is the create response, which omits acl",
    ),
    (
        "draft#/$defs/summary",
        r#"the SDK requires ["acl"], which the server may omit"#,
        "DraftSummary is the list and save response, which always carry acl",
    ),
    (
        "evidence-pack#",
        r#"properties differ: only generated [], only published ["explain"]"#,
        "the published root covers query and replay; explain is query only (QueryResult)",
    ),
    (
        "evidence-pack#",
        r#"properties differ: only generated [], only published ["match"]"#,
        "the published root covers query and replay; match is replay only (ReplayResponse)",
    ),
    (
        "evidence-pack#/$defs/version",
        r#"properties differ: only generated ["text"], only published []"#,
        "lookup adds text to the published version under include_text",
    ),
    (
        "evidence-pack#/$defs/version",
        r#"properties differ: only generated [], only published ["state_hash"]"#,
        "state_hash is returned by lookup at the head only (LookupCurrentVersion)",
    ),
    (
        "query-request#/$defs/traverse_request",
        r#"properties differ: only generated ["include_facets"], only published []"#,
        "TraverseRequest shares VersionProjection; traverse answers include_facets with 400",
    ),
];

/// Every difference between the protocol types and `published` that
/// [`KNOWN`] does not explain, and every [`KNOWN`] entry nothing matched.
fn unexplained(published: &BTreeMap<String, Value>) -> Vec<String> {
    let mut differences: BTreeMap<Difference, BTreeSet<&str>> = BTreeMap::new();
    for (file, ptr, generated) in contracts() {
        let publ = Loc::new(format!("urn:normadb:schema:v1:{file}"), ptr);
        let gen_id = format!("generated:{}", generated.name);
        let gen_docs = BTreeMap::from([(gen_id.clone(), generated.schema)]);
        let mut cmp = Comparer::new(Docs::new(&gen_docs), Docs::new(published), generated.dir);
        cmp.compare(&Loc::new(gen_id, ""), &publ);
        for d in cmp.differences {
            differences.entry(d).or_default().insert(generated.name);
        }
    }
    let mut used = BTreeSet::new();
    let mut report = Vec::new();
    for (d, types) in &differences {
        let label = d.at.label();
        match KNOWN
            .iter()
            .position(|(at, message, _)| *at == label && *message == d.message)
        {
            Some(i) => {
                used.insert(i);
            }
            None => report.push(format!(
                "{label} ({}): {}",
                types.iter().copied().collect::<Vec<_>>().join(", "),
                d.message
            )),
        }
    }
    for (i, (at, message, _)) in KNOWN.iter().enumerate() {
        if !used.contains(&i) {
            report.push(format!("stale KNOWN entry {at}: {message}"));
        }
    }
    report
}

#[test]
fn published_schemas_match_the_protocol_types() {
    let report = unexplained(&published());
    assert!(
        report.is_empty(),
        "{} differences between the protocol types and schemas/:\n  {}",
        report.len(),
        report.join("\n  ")
    );
}

type Drift = (
    &'static str,
    &'static str,
    fn(&mut Value),
    &'static str,
    &'static str,
);

#[test]
fn every_kind_of_drift_is_reported() {
    let drifts: [Drift; 5] = [
        (
            "batch-input",
            "/$defs/erasures/properties",
            |v| drop(v.as_object_mut().unwrap().remove("immediate")),
            "batch-input#/$defs/erasures ",
            r#"properties differ: only generated ["immediate"], only published []"#,
        ),
        (
            "batch-input",
            "/$defs/resolutions/required",
            |v| v.as_array_mut().unwrap().push("confidence".into()),
            "batch-input#/$defs/resolutions ",
            r#"published requires ["confidence"], which the SDK may omit"#,
        ),
        (
            "query-request",
            "/$defs/lifecycle/enum",
            |v| drop(v.as_array_mut().unwrap().pop()),
            "query-request#/$defs/lifecycle ",
            r#"the SDK sends ["\"retracted\""], outside the other side's enum"#,
        ),
        (
            "error",
            "/$defs/body/required",
            |v| *v = serde_json::json!(["code", "details"]),
            "error#/$defs/body ",
            r#"the SDK requires ["message"], which the server may omit"#,
        ),
        (
            "sync-request",
            "/$defs/counts/properties/versions_added",
            |v| *v = serde_json::json!({"type": "string"}),
            "sync-request#/$defs/counts/properties/versions_added ",
            "the server sends String, which the other side rejects",
        ),
    ];
    for (file, ptr, drift, at, message) in drifts {
        let mut published = published();
        let doc = published
            .get_mut(&format!("urn:normadb:schema:v1:{file}"))
            .unwrap();
        drift(doc.pointer_mut(ptr).unwrap());
        let report = unexplained(&published);
        assert!(
            report
                .iter()
                .any(|line| line.starts_with(at) && line.ends_with(message)),
            "{file}#{ptr}: expected {at}... {message} in\n  {}",
            report.join("\n  ")
        );
    }
}
