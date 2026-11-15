//! The seven pack invariant types (spec 05 §6), on the `kt` test pack.

mod common;

use common::*;
use normadb_types::ErrorCode;
use serde_json::{json, Value};

const IV: ErrorCode = ErrorCode::InvariantViolation;

fn vstate(from: &str, to: Option<&str>) -> Value {
    let mut s = json!({"valid_from": from, "lifecycle": "verified", "tier": "machine"});
    if let Some(t) = to {
        s["valid_to"] = json!(t);
    }
    s
}

/// A verified edge state, optionally bounded.
fn verified(from: &str, to: Option<&str>) -> Value {
    json!({"state": vstate(from, to)})
}

async fn sections(db: &Db, uris: &[&str]) {
    let mut b = B::new();
    for (i, u) in uris.iter().enumerate() {
        b = b.node(u, "section", json!({})).version(
            &format!("v{i}"),
            u,
            "Section text.",
            json!({}),
        );
    }
    db.ok(&b).await;
}

#[tokio::test]
async fn acyclic_rejects_closing_a_cycle() {
    let db = db(KT).await;
    sections(&db, &["/s/a", "/s/b", "/s/c"]).await;
    db.ok(&B::new()
        .edge("ab", "refines", "/s/a", "/s/b", json!({}))
        .edge("bc", "refines", "/s/b", "/s/c", json!({})))
        .await;
    let e = assert_rule(
        db.commit(&B::new().edge("ca", "refines", "/s/c", "/s/a", json!({})))
            .await,
        IV,
        "acyclic",
    );
    assert!(!e.details().is_empty());
    sections(&db, &["/s/d"]).await;
    db.ok(&B::new().edge("cd", "refines", "/s/c", "/s/d", json!({})))
        .await;
}

#[tokio::test]
async fn edge_kind_acyclic_flag_is_enforced() {
    let db = db(KT).await;
    db.ok(&B::new()
        .node("/g/1", "group", json!({}))
        .node("/g/2", "group", json!({}))
        .edge("a", "part_of", "/g/1", "/g/2", json!({})))
        .await;
    assert_rule(
        db.commit(&B::new().edge("b", "part_of", "/g/2", "/g/1", json!({})))
            .await,
        IV,
        "acyclic",
    );
}

#[tokio::test]
async fn cardinality_any_day() {
    let db = db(KT).await;
    sections(&db, &["/s/1"]).await;
    db.ok(&B::new()
        .node("/g/1", "group", json!({}))
        .node("/g/2", "group", json!({}))
        .node("/g/3", "group", json!({}))
        .edge(
            "p1",
            "part_of",
            "/s/1",
            "/g/1",
            verified("2000-01-01", Some("2010-01-01")),
        )
        .approve("edge", "p1"))
        .await;
    assert_rule(
        db.commit(
            &B::new()
                .edge(
                    "p2",
                    "part_of",
                    "/s/1",
                    "/g/2",
                    verified("2005-01-01", None),
                )
                .approve("edge", "p2"),
        )
        .await,
        IV,
        "cardinality",
    );
    db.ok(&B::new()
        .edge(
            "p3",
            "part_of",
            "/s/1",
            "/g/3",
            verified("2010-01-01", None),
        )
        .approve("edge", "p3"))
        .await;
}

#[tokio::test]
async fn cardinality_ever() {
    let db = db(KT).await;
    let o = db
        .ok(&B::new().node("/s/1", "section", json!({})).version(
            "s",
            "/s/1",
            "Section text.",
            json!({}),
        ))
        .await;
    let s = o.assigned.versions["s"].get();
    let ev =
        |_r: &str| json!({"evidence": [{"version": {"id": s}, "byte_start": 0, "byte_len": 7}]});
    db.ok(&B::new()
        .node("/h/1", "holding", json!({}))
        .version("h", "/h/1", "Holding.", ev("h"))
        .node("/c/1", "case", json!({"date": "2001-01-01"}))
        .node("/c/2", "case", json!({"date": "2002-01-01"}))
        .version("c1", "/c/1", "Case one.", json!({}))
        .version("c2", "/c/2", "Case two.", json!({}))
        .edge(
            "d1",
            "decided_in",
            "/h/1",
            "/c/1",
            verified("2000-01-01", Some("2001-01-01")),
        )
        .approve("edge", "d1"))
        .await;
    assert_rule(
        db.commit(
            &B::new()
                .edge(
                    "d2",
                    "decided_in",
                    "/h/1",
                    "/c/2",
                    verified("2005-01-01", None),
                )
                .approve("edge", "d2"),
        )
        .await,
        IV,
        "cardinality",
    );
    db.ok(&B::new().edge("d3", "decided_in", "/h/1", "/c/2", json!({})))
        .await;
}

#[tokio::test]
async fn authority_order() {
    let db = db(KT).await;
    sections(&db, &["/s/1", "/s/2"]).await;
    db.ok(&B::new()
        .node("/r/1", "rule", json!({}))
        .version("r", "/r/1", "Rule text.", json!({})))
        .await;
    db.ok(&B::new()
        .edge(
            "ok",
            "implements",
            "/r/1",
            "/s/1",
            verified("2000-01-01", None),
        )
        .approve("edge", "ok"))
        .await;
    assert_rule(
        db.commit(
            &B::new()
                .edge(
                    "bad",
                    "implements",
                    "/s/1",
                    "/s/2",
                    verified("2000-01-01", None),
                )
                .approve("edge", "bad"),
        )
        .await,
        IV,
        "authority_order",
    );
}

#[tokio::test]
async fn required_edge() {
    let db = db(KT).await;
    let o = db
        .ok(&B::new().node("/s/1", "section", json!({})).version(
            "s",
            "/s/1",
            "Section text.",
            json!({}),
        ))
        .await;
    let s = o.assigned.versions["s"].get();
    let ev = json!({"version": {"id": s}, "byte_start": 0, "byte_len": 7});
    let holding = |b: B| {
        b.node("/h/1", "holding", json!({}))
            .version(
                "h",
                "/h/1",
                "Holding.",
                json!({"evidence": [ev.clone()], "state": vstate("2000-01-01", None)}),
            )
            .approve("version", "h")
            .node("/c/1", "case", json!({"date": "2001-01-01"}))
            .version("c", "/c/1", "Case.", json!({}))
    };
    assert_rule(db.commit(&holding(B::new())).await, IV, "required_edge");
    assert_rule(
        db.commit(&holding(B::new()).edge("d", "decided_in", "/h/1", "/c/1", json!({})))
            .await,
        IV,
        "required_edge",
    );
    db.ok(&holding(B::new())
        .edge(
            "d",
            "decided_in",
            "/h/1",
            "/c/1",
            verified("2000-01-01", None),
        )
        .approve("edge", "d"))
        .await;
}

#[tokio::test]
async fn required_attr() {
    let db = db(KT).await;
    let missing = B::new()
        .node("/c/1", "case", json!({}))
        .version("c", "/c/1", "Case.", json!({}));
    assert_rule(db.commit(&missing).await, IV, "required_attr");
    let empty =
        B::new()
            .node("/c/1", "case", json!({"date": ""}))
            .version("c", "/c/1", "Case.", json!({}));
    assert_rule(db.commit(&empty).await, IV, "required_attr");
    db.ok(&B::new()
        .node("/c/1", "case", json!({"date": "2001-01-01"}))
        .version("c", "/c/1", "Case.", json!({})))
        .await;
    db.ok(&B::new().node("/c/2", "case", json!({})).version(
        "c",
        "/c/2",
        "Case.",
        json!({"attrs": {"date": "2002-01-01"}}),
    ))
    .await;
}

#[tokio::test]
async fn unique_attr() {
    let db = db(KT).await;
    db.ok(&B::new().node("/e/1", "entity", json!({"code": "X1"})))
        .await;
    assert_rule(
        db.commit(&B::new().node("/e/2", "entity", json!({"code": "X1"})))
            .await,
        IV,
        "unique_attr",
    );
    assert_rule(
        db.commit(&B::new().node("/e/3", "entity", json!({"code": "Y"})).node(
            "/e/4",
            "entity",
            json!({"code": "Y"}),
        ))
        .await,
        IV,
        "unique_attr",
    );
    db.ok(&B::new().node("/e/5", "entity", json!({"code": "X2"})))
        .await;
}

#[tokio::test]
async fn edge_valid_within() {
    let db = db(KT).await;
    db.ok(&B::new()
        .node("/s/1", "section", json!({}))
        .version(
            "s",
            "/s/1",
            "Section text.",
            json!({"state": vstate("2000-01-01", Some("2010-01-01"))}),
        )
        .approve("version", "s")
        .node("/c/1", "case", json!({"date": "2001-01-01"}))
        .version("c", "/c/1", "Case.", json!({})))
        .await;
    assert_rule(
        db.commit(
            &B::new()
                .edge("e", "cites", "/c/1", "/s/1", verified("1995-01-01", None))
                .approve("edge", "e"),
        )
        .await,
        IV,
        "edge_valid_within",
    );
    db.ok(&B::new()
        .edge(
            "e",
            "cites",
            "/c/1",
            "/s/1",
            verified("2001-01-01", Some("2009-01-01")),
        )
        .approve("edge", "e"))
        .await;
}
