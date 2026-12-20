//! Lookup (with history), text and traverse (with cursors).
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use common::*;
use normadb_query::{LookupRequest, TextRequest, TraverseRequest};
use normadb_types::ErrorCode;
use serde_json::{json, Value};

const S1: &str = "/us/ny/lab/s1";

fn lk(v: Value) -> LookupRequest {
    serde_json::from_value(v).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn lookup_current_and_history() {
    let db = db(LEGAL).await;
    let o = db
        .ok(&B::new()
            .node(S1, "statute_section", json!({}))
            .vp(
                "v1",
                S1,
                "First text.",
                json!({"title": "§ 1", "state": {"valid_from": "2000-01-01", "valid_to": "2010-01-01", "tier": "machine"}}),
            )
            .vp(
                "v2",
                S1,
                "Second text.",
                json!({"title": "§ 1", "state": {"valid_from": "2010-01-01", "tier": "machine"}}),
            )
            .vp(
                "fr",
                S1,
                "Deuxième texte.",
                json!({"variant": "fr", "state": {"valid_from": "2010-01-01", "tier": "machine", "flags": ["translation"]}}),
            )
            .node("/courts/1", "court", json!({})))
        .await;
    let r = db
        .engine
        .lookup(
            &reader(&[]),
            &lk(json!({"uris": [S1, "/nope"], "as_of": "2005-01-01", "lifecycle": any_life()})),
        )
        .await
        .unwrap();
    let res = r.results[0].as_ref().unwrap();
    assert_eq!(res.node.uri, S1);
    assert_eq!(res.node.kind, "statute_section");
    assert_eq!(res.node.authority, 80);
    assert_eq!(res.versions.len(), 1);
    assert_eq!(res.versions[0].version_id(), vid(&o, "v1"));
    assert!(res.versions[0].text().is_none());
    assert_eq!(r.results[1], None);
    let r = db
        .engine
        .lookup(
            &reader(&[]),
            &lk(json!({"uris": [S1], "history": true, "lifecycle": any_life(), "include_text": true})),
        )
        .await
        .unwrap();
    let vs: Vec<_> = r.results[0]
        .as_ref()
        .unwrap()
        .versions
        .iter()
        .map(|v| (v.version_id(), v.text().unwrap().to_owned()))
        .collect();
    assert_eq!(
        vs,
        vec![
            (vid(&o, "v1"), "First text.".to_owned()),
            (vid(&o, "v2"), "Second text.".to_owned()),
            (vid(&o, "fr"), "Deuxième texte.".to_owned()),
        ]
    );
    let node_id = r.results[0].as_ref().unwrap().node.node_id;
    let r = db
        .engine
        .lookup(
            &reader(&[]),
            &lk(json!({"node_ids": [node_id.get()], "variants": ["fr"], "lifecycle": any_life()})),
        )
        .await
        .unwrap();
    let v = &r.results[0].as_ref().unwrap().versions;
    assert_eq!(v.len(), 1);
    assert_eq!(
        v[0].as_current().unwrap().version.flags,
        vec!["translation"]
    );
    let r = db
        .engine
        .lookup(&reader(&[]), &lk(json!({"uris": [S1], "history": true})))
        .await
        .unwrap();
    assert_eq!(r.results, vec![None]);
    let r = db
        .engine
        .lookup(&reader(&[]), &lk(json!({"uris": ["/courts/1"]})))
        .await
        .unwrap();
    let c = r.results[0].as_ref().unwrap();
    assert_eq!(c.node.kind, "court");
    assert!(c.versions.is_empty());
    assert!(serde_json::from_value::<LookupRequest>(json!({"uris": [], "x": 1})).is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn text_spans_cross_blocks_exactly() {
    let db = db(LEGAL).await;
    let unit = "Clause é — 条款 ";
    let text: String = unit.repeat(200_000 / unit.len());
    let o = db
        .ok(&B::new()
            .node(S1, "statute_section", json!({}))
            .vp("a", S1, &text, json!({})))
        .await;
    let v = vid(&o, "a").get();
    let mut spans = Vec::new();
    for edge in [65_533usize, 65_536, 131_066, 131_072] {
        for d in [-7i64, -1, 0, 1, 9] {
            let mut s = usize::try_from(edge as i64 + d).unwrap();
            while !text.is_char_boundary(s) {
                s += 1;
            }
            let mut e = s + 23;
            while !text.is_char_boundary(e) {
                e += 1;
            }
            spans.push((s, e));
        }
    }
    spans.push((0, text.len()));
    let req: TextRequest = serde_json::from_value(json!({
        "lifecycle": any_life(),
        "spans": spans.iter().map(|&(s, e)| json!({"version_id": v, "byte_start": s, "byte_len": e - s}))
            .chain(std::iter::once(json!({"version_id": 999_999, "byte_start": 0, "byte_len": 1})))
            .collect::<Vec<_>>()
    }))
    .unwrap();
    let r = db.engine.text(&reader(&[]), &req).await.unwrap();
    for (i, &(s, e)) in spans.iter().enumerate() {
        assert_eq!(
            r.spans[i].as_ref().unwrap().text,
            &text[s..e],
            "span {s}..{e}"
        );
    }
    assert_eq!(r.spans.last().unwrap(), &None);
    let bad: TextRequest = serde_json::from_value(json!({
        "lifecycle": any_life(),
        "spans": [{"version_id": v, "byte_start": text.len(), "byte_len": 1}]
    }))
    .unwrap();
    let e = db.engine.text(&reader(&[]), &bad).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::InvalidRequest);
    let r = db
        .query(json!({"query": {"text": "clause"}, "lifecycle": any_life(), "budget": {"max_bytes": 1_000_000}}))
        .await;
    assert_eq!(r.pack.items[0].passages[0].text, text);
}

async fn citations(sealed: usize) -> Db {
    let db = db(LEGAL).await;
    let mut b = B::new()
        .node(S1, "statute_section", json!({}))
        .vp("hub", S1, "Hub.", json!({}));
    for i in 0..5 {
        let u = format!("/us/ny/cite/{i}");
        b = b
            .node(&u, "statute_section", json!({}))
            .vp(&format!("v{i}"), &u, "Citing section.", json!({}))
            .edge(
                &format!("e{i}"),
                "cites",
                &u,
                S1,
                json!({"state": {"valid_from": format!("200{}-01-01", 2 * i), "tier": "machine"}}),
            );
    }
    for j in 0..sealed {
        let u = format!("/us/ny/cite/sealed{j}");
        b = b
            .node(&u, "statute_section", json!({}))
            .vp(
                &format!("s{j}"),
                &u,
                "Sealed citing section.",
                json!({"state": {"valid_from": "2000-01-01", "tier": "machine",
                                 "acl": {"allow": ["court:sealed"]}}}),
            )
            .edge(
                &format!("h{j}"),
                "cites",
                &u,
                S1,
                json!({"state": {"valid_from": format!("200{}-06-01", 2 * j + 3), "tier": "machine"}}),
            );
    }
    db.ok(&b).await;
    db
}

async fn traverse_pages(db: &Db) -> Vec<(Vec<String>, Option<String>)> {
    let mut pages = Vec::new();
    let mut cursor: Option<String> = None;
    loop {
        let req: TraverseRequest = serde_json::from_value(json!({
            "node": S1, "direction": "in", "limit": 2, "lifecycle": any_life(), "cursor": cursor
        }))
        .unwrap();
        let r = db.engine.traverse(&reader(&[]), &req).await.unwrap();
        let uris = r.entries.iter().map(|e| e.far.uri.clone()).collect();
        cursor.clone_from(&r.next_cursor);
        pages.push((uris, r.next_cursor));
        if cursor.is_none() {
            return pages;
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn traverse_cursors_do_not_count_hidden_entries() {
    let open = traverse_pages(&citations(0).await).await;
    let sealed = traverse_pages(&citations(3).await).await;
    assert_eq!(open.len(), 3, "{open:?}");
    assert_eq!(open, sealed);
}

#[tokio::test(flavor = "multi_thread")]
async fn traverse_cursors_pin_their_commit_and_bind_the_read_context() {
    let db = citations(3).await;
    let req = |cursor: Option<String>, lifecycle: Value| -> TraverseRequest {
        serde_json::from_value(json!({
            "node": S1, "direction": "in", "limit": 2, "lifecycle": lifecycle, "cursor": cursor
        }))
        .unwrap()
    };
    let first = db
        .engine
        .traverse(&reader(&[]), &req(None, any_life()))
        .await
        .unwrap();
    let cursor = first.next_cursor.clone().unwrap();
    db.ok(&B::new()
        .node("/us/ny/cite/late", "statute_section", json!({}))
        .vp(
            "late",
            "/us/ny/cite/late",
            "Late citing section.",
            json!({}),
        )
        .edge(
            "late-e",
            "cites",
            "/us/ny/cite/late",
            S1,
            json!({"state": {"valid_from": "2020-01-01", "tier": "machine"}}),
        ))
    .await;
    let mut seen: Vec<String> = first.entries.iter().map(|e| e.far.uri.clone()).collect();
    let mut next = Some(cursor.clone());
    while let Some(c) = next {
        let page = db
            .engine
            .traverse(&reader(&[]), &req(Some(c), any_life()))
            .await
            .unwrap();
        assert_eq!(page.context.tx, first.context.tx);
        seen.extend(page.entries.iter().map(|e| e.far.uri.clone()));
        next = page.next_cursor;
    }
    assert_eq!(seen.len(), 5, "{seen:?}");
    assert!(seen
        .iter()
        .all(|u| !u.contains("late") && !u.contains("sealed")));

    let foreign = [
        db.engine
            .traverse(
                &reader(&["court:sealed"]),
                &req(Some(cursor.clone()), any_life()),
            )
            .await,
        db.engine
            .traverse(
                &reader(&[]),
                &req(Some(cursor.clone()), json!(["verified"])),
            )
            .await,
        db.engine
            .traverse(
                &reader(&[]),
                &req(Some("bm90LWEtY3Vyc29y".into()), any_life()),
            )
            .await,
    ];
    for r in foreign {
        assert_eq!(r.unwrap_err().code(), ErrorCode::InvalidRequest);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn traverse_pages_with_a_cursor() {
    let db = db(LEGAL).await;
    let mut b = B::new()
        .node(S1, "statute_section", json!({}))
        .vp("hub", S1, "Hub.", json!({}));
    for i in 0..7 {
        let u = format!("/us/ny/cite/{i}");
        b = b
            .node(&u, "statute_section", json!({}))
            .vp(
                &format!("v{i}"),
                &u,
                &format!("Citing section {i}."),
                json!({}),
            )
            .edge(
                &format!("e{i}"),
                "cites",
                &u,
                S1,
                json!({"evidence": span(&format!("v{i}"), 0, 6),
                       "state": {"valid_from": format!("200{i}-01-01"), "tier": "machine"}}),
            );
    }
    b = b
        .node("/us/ny/cite/sealed", "statute_section", json!({}))
        .vp(
            "vs",
            "/us/ny/cite/sealed",
            "Sealed citing section.",
            json!({"state": {"valid_from": "2000-01-01", "tier": "machine", "acl": {"allow": ["court:sealed"]}}}),
        )
        .edge("es", "cites", "/us/ny/cite/sealed", S1, json!({}));
    let o = db.ok(&b).await;
    let tr = |cursor: Option<String>| -> TraverseRequest {
        serde_json::from_value(json!({
            "node": S1, "direction": "in", "edge_kinds": ["cites"], "limit": 3,
            "lifecycle": any_life(), "cursor": cursor
        }))
        .unwrap()
    };
    let mut all = Vec::new();
    let mut cursor = None;
    let mut pages = 0;
    loop {
        let r = db
            .engine
            .traverse(&reader(&[]), &tr(cursor.clone()))
            .await
            .unwrap();
        pages += 1;
        assert_eq!(r.node.as_ref().unwrap().uri, S1);
        assert!(r.entries.len() <= 3);
        all.extend(r.entries);
        match r.next_cursor {
            Some(c) => cursor = Some(c),
            None => break,
        }
    }
    assert_eq!(pages, 3);
    assert_eq!(all.len(), 7);
    let froms: Vec<_> = all.iter().map(|e| e.state.valid_from).collect();
    let mut sorted = froms.clone();
    sorted.sort_by(|a, b| b.cmp(a));
    assert_eq!(froms, sorted);
    assert!(all
        .iter()
        .all(|e| e.kind == "cites" && e.far.uri.starts_with("/us/ny/cite/")));
    assert!(all.iter().all(|e| e.far.uri != "/us/ny/cite/sealed"));
    let e0 = all.iter().find(|e| e.edge_id == eid(&o, "e0")).unwrap();
    assert_eq!(e0.evidence.unwrap().version_id, vid(&o, "v0"));
    let r: TraverseRequest = serde_json::from_value(json!({
        "node": S1, "direction": "in", "lifecycle": any_life(), "limit": 1000
    }))
    .unwrap();
    let r = db
        .engine
        .traverse(&reader(&["court:sealed"]), &r)
        .await
        .unwrap();
    assert_eq!(r.entries.len(), 8);
    assert!(r.next_cursor.is_none());
    let out: TraverseRequest = serde_json::from_value(json!({
        "node": "/us/ny/cite/0", "direction": "out", "lifecycle": any_life()
    }))
    .unwrap();
    let r = db.engine.traverse(&reader(&[]), &out).await.unwrap();
    assert_eq!(r.entries.len(), 1);
    assert_eq!(r.entries[0].far.uri, S1);
    let first = db.engine.traverse(&reader(&[]), &tr(None)).await.unwrap();
    let mut other = out.clone();
    other.cursor = first.next_cursor;
    let e = db.engine.traverse(&reader(&[]), &other).await.unwrap_err();
    assert_eq!(e.code(), ErrorCode::InvalidRequest);
    let mut bad = out.clone();
    bad.limit = Some(1001);
    assert_eq!(
        db.engine
            .traverse(&reader(&[]), &bad)
            .await
            .unwrap_err()
            .code(),
        ErrorCode::InvalidRequest
    );
    let mut bad = out.clone();
    bad.edge_kinds = vec!["nope".into()];
    assert_eq!(
        db.engine
            .traverse(&reader(&[]), &bad)
            .await
            .unwrap_err()
            .code(),
        ErrorCode::InvalidRequest
    );
    let mut hidden = out.clone();
    hidden.node = "/us/ny/cite/sealed".into();
    let r = db.engine.traverse(&reader(&[]), &hidden).await.unwrap();
    assert!(r.node.is_none() && r.entries.is_empty());
}
