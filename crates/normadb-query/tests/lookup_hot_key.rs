//! Lookup on a hot key: many versions of one node spread over several
//! segments (void versions and two variants among them). The batched
//! version-row read, the concurrent text reads and the scalar pre-check of
//! version state must give exactly the per-version answer: every visible
//! version in `(valid_from, asserted_at, version_id)` order, its own text,
//! `history: false` agreeing with the history intervals, and the
//! `include_text` / `variants` options only removing information.
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use std::collections::BTreeMap;

use common::*;
use normadb_query::{LookupRequest, LookupResponse, LookupVersion};
use normadb_types::{Day, Identity, VersionId};
use serde_json::{json, Value};

const COMMITS: usize = 4;
const PER_COMMIT: usize = 12;
const AS_OF: &str = "2015-06-01";

fn d(s: &str) -> Day {
    Day::parse_iso(s).unwrap()
}

fn lk(v: Value) -> LookupRequest {
    serde_json::from_value(v).unwrap()
}

async fn lookup(db: &Db, who: &Identity, v: Value) -> LookupResponse {
    db.engine.lookup(who, &lk(v)).await.unwrap()
}

/// What was committed for one version.
struct Want {
    text: String,
    variant: &'static str,
    void: bool,
}

/// One node with `COMMITS * PER_COMMIT` versions, one commit (and so at
/// least one segment) per `PER_COMMIT` of them; valid-from years are
/// interleaved across commits so every segment holds early and late
/// versions.
async fn hot_key() -> (Db, BTreeMap<VersionId, Want>) {
    let db = db(TT).await;
    let mut want = BTreeMap::new();
    for c in 0..COMMITS {
        let mut b = B::new();
        if c == 0 {
            b = b.node("/h/1", "section", json!({}));
        }
        let mut refs = Vec::new();
        for j in 0..PER_COMMIT {
            let i = j * COMMITS + c;
            let r = format!("v{i}");
            let year = 1980 + i;
            let variant = if i.is_multiple_of(3) { "fr" } else { "en" };
            let void = i % 5 == 4;
            let text = if void {
                String::new()
            } else {
                format!("Rule number {i}, as published in {year}.")
            };
            let mut extra = json!({
                "variant": variant,
                "state": {
                    "valid_from": format!("{year}-01-01"),
                    "asserted_at": format!("{year}-02-01"),
                    "lifecycle": "verified",
                    "tier": "machine",
                },
            });
            b = if void {
                extra["void"] = json!(true);
                b.version(&r, "/h/1", &text, extra)
            } else {
                b.vp(&r, "/h/1", &text, extra)
            }
            .approve("version", &r);
            refs.push((r, text, variant, void));
        }
        let o = db.ok(&b).await;
        for (r, text, variant, void) in refs {
            want.insert(
                vid(&o, &r),
                Want {
                    text,
                    variant,
                    void,
                },
            );
        }
    }
    assert!(
        db.head().await.segments.len() >= 2,
        "the versions must span several segments"
    );
    (db, want)
}

fn strip_text(r: &LookupResponse) -> Value {
    let mut j = serde_json::to_value(r).unwrap();
    for res in j["results"].as_array_mut().unwrap() {
        for v in res["versions"].as_array_mut().unwrap() {
            v.as_object_mut().unwrap().remove("text");
        }
    }
    j
}

#[tokio::test(flavor = "multi_thread")]
async fn lookup_on_a_hot_key_matches_per_version_reads() {
    let (db, want) = hot_key().await;
    let who = reader(&[]);

    let full = lookup(
        &db,
        &who,
        json!({"uris": ["/h/1"], "history": true, "include_text": true}),
    )
    .await;
    assert_eq!(full.results.len(), 1);
    let res = full.results[0].as_ref().expect("node resolves");
    let hist: Vec<_> = res
        .versions
        .iter()
        .map(|v| v.as_history().expect("history shape").clone())
        .collect();
    assert_eq!(hist.len(), want.len());
    let mut prev: Option<(Day, VersionId)> = None;
    for h in &hist {
        let w = &want[&h.version_id];
        assert_eq!(h.variant, w.variant);
        assert_eq!(h.void, w.void, "{}", h.version_id);
        assert_eq!(h.text.as_deref(), Some(w.text.as_str()), "{}", h.version_id);
        let key = (h.valid_from, h.version_id);
        if let Some(p) = prev {
            assert!(p < key, "history order: {p:?} then {key:?}");
        }
        prev = Some(key);
    }

    let again = lookup(
        &db,
        &who,
        json!({"uris": ["/h/1"], "history": true, "include_text": true}),
    )
    .await;
    assert_eq!(
        serde_json::to_value(&again).unwrap(),
        serde_json::to_value(&full).unwrap()
    );
    let bare = lookup(&db, &who, json!({"uris": ["/h/1"], "history": true})).await;
    for v in &bare.results[0].as_ref().unwrap().versions {
        assert!(v.as_history().unwrap().text.is_none());
    }
    assert_eq!(strip_text(&bare), strip_text(&full));

    let fr = lookup(
        &db,
        &who,
        json!({"uris": ["/h/1"], "history": true, "include_text": true, "variants": ["fr"]}),
    )
    .await;
    let fr_ids: Vec<_> = fr.results[0]
        .as_ref()
        .unwrap()
        .versions
        .iter()
        .map(|v| v.as_history().unwrap().clone())
        .collect();
    let expect_fr: Vec<_> = hist.iter().filter(|h| h.variant == "fr").cloned().collect();
    assert!(!expect_fr.is_empty());
    assert_eq!(
        serde_json::to_value(&fr_ids).unwrap(),
        serde_json::to_value(&expect_fr).unwrap()
    );

    let as_of = d(AS_OF);
    let expect_cur: Vec<_> = hist
        .iter()
        .filter(|h| {
            !h.void
                && h.effective
                    .iter()
                    .any(|iv| iv.from.is_none_or(|f| f <= as_of) && iv.to.is_none_or(|t| as_of < t))
        })
        .collect();
    assert!(!expect_cur.is_empty());
    for (variants, text) in [
        (json!([]), true),
        (json!([]), false),
        (json!(["en"]), true),
        (json!(["fr"]), false),
    ] {
        let cur = lookup(
            &db,
            &who,
            json!({"uris": ["/h/1"], "as_of": AS_OF, "include_text": text, "variants": variants}),
        )
        .await;
        let vs = &cur.results[0].as_ref().unwrap().versions;
        let keep: Vec<_> = expect_cur
            .iter()
            .filter(|h| {
                variants
                    .as_array()
                    .unwrap()
                    .iter()
                    .all(|v| v.as_str() == Some(h.variant.as_str()))
            })
            .collect();
        assert_eq!(vs.len(), keep.len(), "variants {variants} text {text}");
        for (v, h) in vs.iter().zip(keep) {
            let LookupVersion::Current(c) = v else {
                panic!("current shape expected");
            };
            assert_eq!(c.version.version_id, h.version_id);
            assert_eq!(c.version.variant, h.variant);
            assert_eq!(c.version.title, h.title);
            assert_eq!(c.version.valid_from, h.valid_from);
            assert_eq!(c.version.valid_to, h.valid_to);
            assert_eq!(c.version.asserted_at, h.asserted_at);
            assert_eq!(c.version.text_sha256, h.text_sha256);
            assert_eq!(c.version.tier, h.tier);
            assert_eq!(c.version.flags, h.flags);
            if text {
                assert_eq!(c.text.as_deref(), Some(want[&h.version_id].text.as_str()));
            } else {
                assert!(c.text.is_none());
            }
        }
    }
}
