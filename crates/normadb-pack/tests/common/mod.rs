//! Shared fixtures for the integration tests.
#![allow(
    dead_code,
    unreachable_pub,
    reason = "shared by several test binaries; each uses a different subset, so `expect` would be unfulfilled in some"
)]
#![expect(
    clippy::expect_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

pub const LEGAL: &str = include_str!("../../../../packs/legal.pack.toml");
pub const CLINICAL: &str = include_str!("../../../../packs/clinical.pack.toml");

/// A small valid pack exercising every section.
pub const MINIMAL: &str = r#"
[pack]
id = "mini"
version = "0.1.0"
normadb = "0.1"

[[tier]]
name = "machine"
rank = 10

[[tier]]
name = "expert"
rank = 30

[[principal_class]]
name = "human"

[[flag]]
name = "disputed"
bit = 8

[[node_kind]]
name = "section"
class = "authority"
authority = 80

[[node_kind]]
name = "term"
class = "entity"
authority = 0
text = "optional"

[[edge_kind]]
name = "uses_term"
id = 1
from = ["class:authority"]
to = ["term"]

[[edge_kind]]
name = "defined_by"
id = 2
from = ["term"]
to = ["section"]
evidence = "required"

[[edge_kind]]
name = "overrules"
id = 3
from = ["section"]
to = ["section"]
negative = true
category = 0
severity_labels = { "255" = "overruled" }

[graph]
priority = ["verified_first", "negative_first", "severity_desc", "authority_desc", "valid_from_desc"]

[[invariant]]
type = "acyclic"
edge_kinds = ["overrules"]

[[invariant]]
type = "authority_order"
edge_kind = "defined_by"
relation = "src_le_dst"

[[invariant]]
type = "cardinality"
edge_kind = "defined_by"
direction = "out"
max = 1
scope = "any_day"

[[invariant]]
type = "edge_valid_within"
edge_kind = "uses_term"
endpoint = "both"

[[invariant]]
type = "required_edge"
node_kind = "term"
edge_kind = "defined_by"
direction = "out"
min = 1

[[invariant]]
type = "required_attr"
edge_kind = "overrules"
keys = ["reason"]

[[invariant]]
type = "unique_attr"
node_kind = "term"
key = "slug"
within = "scope"

[[trigger]]
name = "overrule_reopens"
event = "edge_verified"
edge_kind = "overrules"
anchor = "dst"
select = { edge_kind = "uses_term", direction = "out", when = "valid_at_event" }
target = "edges"
set_flag = "disputed"

[[trigger]]
name = "closed_reopens"
event = "version_ended"
node_kind = "section"
select = { edge_kind = "defined_by", direction = "in", when = "always" }
target = "far_versions"
set_flag = "reverify_needed"
max_targets = 10

[[review_rule]]
entity = "version"
kinds = ["section"]
tier = "expert"
min_approvals = 2
allowed_classes = ["human"]
forbid_self_review = true

[[review_rule]]
entity = "edge"
min_approvals = 1

[[facet]]
name = "issuer"
on = "node"
key = "issuer"
max_values = 16

[[vector_space]]
name = "default"
dim = 64
metric = "cosine"
clip = "auto"

[[vector_space]]
name = "raw"
dim = 8
metric = "dot"
clip = 0.5

[[pattern]]
name = "sec"
regex = '(?i)sec\.\s*\d+'
normalize = "collapse_space"

[[analyzer]]
name = "exact"
tokenizer = "unicode_v1"
atomic = ["sec"]
filters = ["nfkc_v1", "lowercase_v1"]

[[analyzer]]
name = "fr_stem"
tokenizer = "whitespace_v1"
filters = ["lowercase_v1", "fr_snowball_v1"]

[[lexical_field]]
name = "body"
source = "passage"
analyzer = "exact"
analyzer_by_variant = { fr = "fr_stem" }

[[lexical_field]]
name = "title"
source = "title"
analyzer = "exact"
boost = 150

[bm25]
k1_milli = 1200
b_milli = 750

[rerank]
rrf_k = 60
vector_weight = 1
lexical_weight = 1

[[rerank.authority]]
level = 80
bonus = 3000000

[[rerank.recency]]
max_age_days = 365
bonus = 1000000

[[rerank.flag]]
flag = "reverify_needed"
penalty = 2000000

[rerank.negative]
penalty = 100

[[closure_profile]]
name = "default"
max_nodes = 10
negative_per_seed = 3

[[closure_profile.rule]]
name = "definitions"
seed_kinds = ["section"]
steps = [{ edge_kind = "uses_term", direction = "out" },
         { edge_kind = "defined_by", direction = "out" }]
limit = 5
required = true
excerpt = "target_span"
"#;

/// Replaces exactly one occurrence of `from` in `text`.
pub fn edit(text: &str, from: &str, to: &str) -> String {
    assert_eq!(
        text.matches(from).count(),
        1,
        "fixture edit {from:?} must match once"
    );
    text.replacen(from, to, 1)
}

/// Messages of every detail of a failed parse.
pub fn errors_of(text: &str) -> Vec<String> {
    let err = normadb_pack::DomainPack::parse(text).expect_err("pack should be rejected");
    let mut msgs: Vec<String> = err.details().iter().map(|d| d.message.clone()).collect();
    if msgs.is_empty() {
        msgs.push(err.message().to_owned());
    }
    msgs
}

/// Asserts that parsing fails with some message containing `needle`.
pub fn assert_rejects(text: &str, needle: &str) {
    let msgs = errors_of(text);
    assert!(
        msgs.iter().any(|m| m.contains(needle)),
        "expected an error containing {needle:?}, got {msgs:#?}"
    );
}
