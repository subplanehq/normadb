//! What `GET /changes` shows of nodes and edges the caller cannot read
//! and of erased nodes.
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use common::*;
use normadb_types::Permission;
use serde_json::{json, Value};

const SEALED: &str = "court:sealed";
const TERM: &str = "/terms/wage";
const TERM_ALIAS: &str = "/terms/pay";
const TS5: &str = "/us/ny/lab/s205";

async fn changes(c: &Client, query: &str) -> Value {
    c.get(&format!("/v1/db/law/changes?{query}")).await.ok(200)
}

fn rows<'a>(r: &'a Value, entity: &str, id: &Value) -> Vec<&'a Value> {
    r["changes"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|c| c["entity"] == entity && c["id"] == *id)
        .collect()
}

fn sealed(mut row: Value) -> Value {
    row["state"]["acl"] = json!({"allow": [SEALED]});
    row
}

fn special_rule(r: &str, src: &str, dst: &str) -> Value {
    json!({"ref": r, "kind": "special_rule_of", "src": src, "dst": dst,
           "source": source("https://example.org/edges"),
           "state": {"valid_from": "2020-01-01", "tier": "machine"}})
}

fn mention(r: &str, version: &Value, text: &str, node: &str) -> Value {
    json!({"ref": r, "version": version, "byte_start": 0, "byte_len": 8,
           "surface": &text[..8], "source": source("https://example.org/mentions"),
           "resolution": {"node": node, "confidence": 9000, "lifecycle": "proposed"}})
}

async fn tx_of(c: &Client, table: &str, row: Value) -> (u64, Value) {
    let st = committed(c, "law", &[(table, vec![row])]).await;
    (st["tx"].as_u64().unwrap(), st["assigned"][table].clone())
}

#[tokio::test(flavor = "multi_thread")]
async fn changes_hide_edges_and_mentions_whose_ends_the_caller_cannot_read() {
    let mut tokens = standard_tokens();
    tokens.push(token(
        "insider-token",
        "insider",
        &[SEALED],
        &["law"],
        &[Permission::Read],
    ));
    let server = start(static_config(tokens)).await;
    let anon = Client::new(server.addr(), None);
    let alice = anon.as_("alice-token");
    let reader = anon.as_("reader-token");
    let insider = anon.as_("insider-token");
    create_legal(&anon, "law", None).await;
    let term = |uri: &str| json!({"uri": uri, "kind": "defined_term"});
    let st = committed(
        &alice,
        "law",
        &[
            (
                "nodes",
                vec![
                    tnode(TS1),
                    tnode(TS2),
                    tnode(TS3),
                    tnode(TS4),
                    term(TERM),
                    term(TERM_ALIAS),
                ],
            ),
            (
                "versions",
                vec![
                    tversion("open", TS1, T_ORIG, "2020-01-01", None),
                    sealed(tversion("sealed", TS2, T_OVERTIME, "2020-01-01", None)),
                    tversion("mixed", TS3, T_REPEAL, "2020-01-01", None),
                    sealed(tversion("draft", TS3, T_BREAKS, "2024-01-01", None)),
                ],
            ),
            (
                "passages",
                vec![
                    tpassage("open", T_ORIG),
                    tpassage("sealed", T_OVERTIME),
                    tpassage("mixed", T_REPEAL),
                    tpassage("draft", T_BREAKS),
                ],
            ),
            ("redirects", vec![json!({"node": TS4, "to": TS2})]),
        ],
    )
    .await;
    let nodes = &st["assigned"]["nodes"];
    let from = st["tx"].as_u64().unwrap();
    let open = json!({"id": st["assigned"]["versions"]["open"]});
    let draft = json!({"id": st["assigned"]["versions"]["draft"]});

    let (_, src) = tx_of(&alice, "edges", special_rule("src", TS2, TS1)).await;
    let (_, dst) = tx_of(&alice, "edges", special_rule("dst", TS1, TS2)).await;
    let (_, class) = tx_of(&alice, "edges", special_rule("class", TS4, TS1)).await;
    let (_, anchor) = tx_of(&alice, "mentions", mention("m", &draft, T_BREAKS, TERM)).await;
    let mut through = special_rule("through", TS1, TS1);
    through["kind"] = json!("uses_term");
    through["dst"] = Value::Null;
    through["dst_mention"] = json!({"id": anchor["m"]});
    let (_, through) = tx_of(&alice, "edges", through).await;
    let (_, resolved) = tx_of(&alice, "mentions", mention("r", &open, T_ORIG, TS2)).await;
    let mixed = committed(
        &alice,
        "law",
        &[
            ("nodes", vec![tnode(TS5)]),
            ("edges", vec![special_rule("named", TS2, TS5)]),
        ],
    )
    .await;
    let mixed_tx = mixed["tx"].as_u64().unwrap();
    let named = mixed["assigned"]["edges"]["named"].clone();
    let (last, shown) = tx_of(&alice, "edges", special_rule("shown", TS1, TS3)).await;

    let every = format!("from_tx={from}&include_created_by=true");
    let all = changes(&insider, &every).await;
    let seen = changes(&reader, &every).await;
    for (entity, id, what) in [
        ("edge", &src["src"], "its source node is sealed"),
        ("edge", &dst["dst"], "its destination node is sealed"),
        (
            "edge",
            &class["class"],
            "its source redirects to a sealed node",
        ),
        (
            "edge",
            &through["through"],
            "its target mention is in a sealed version",
        ),
        ("edge", &named, "its source node is sealed"),
        ("mention", &anchor["m"], "it is in a sealed version"),
        ("mention", &resolved["r"], "it resolves to a sealed node"),
    ] {
        assert_eq!(rows(&all, entity, id).len(), 1, "{what}: {all}");
        assert!(rows(&seen, entity, id).is_empty(), "{what}: {seen}");
    }
    assert!(!seen.to_string().contains(TS2), "{seen}");
    assert_eq!(rows(&seen, "edge", &shown["shown"]).len(), 1, "{seen}");
    assert_eq!(rows(&seen, "edge", &shown["shown"])[0]["uri"], TS1);
    let ts5 = &mixed["assigned"]["nodes"][TS5];
    assert_eq!(rows(&all, "node", ts5)[0]["created_by"], "alice", "{all}");
    assert_eq!(
        rows(&seen, "node", ts5)[0]["created_by"],
        Value::Null,
        "only a hidden row names the batch's principal: {seen}"
    );

    let first = changes(&reader, &format!("from_tx={from}&limit=1")).await;
    assert_eq!(first["next_from_tx"], mixed_tx, "{first}");
    assert_eq!(first["changes"].as_array().unwrap().len(), 1, "{first}");
    let second = changes(&reader, &format!("from_tx={mixed_tx}&limit=1")).await;
    assert_eq!(second["next_from_tx"], last, "{second}");
    assert_eq!(second["changes"].as_array().unwrap().len(), 1, "{second}");

    let seeded = changes(&reader, &format!("from_tx={}&limit=1", from - 1)).await;
    for (uri, listed) in [
        (TS1, true),
        (TS2, false),
        (TS3, true),
        (TS4, false),
        (TERM, true),
    ] {
        assert_eq!(
            !rows(&seeded, "node", &nodes[uri]).is_empty(),
            listed,
            "{uri}: {seeded}"
        );
    }
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn changes_show_erased_nodes_as_the_scrub_leaves_them() {
    let server = start(static_config(standard_tokens())).await;
    let anon = Client::new(server.addr(), None);
    let alice = anon.as_("alice-token");
    let reader = anon.as_("reader-token");
    create_legal(&anon, "law", None).await;
    let st = committed(
        &alice,
        "law",
        &[
            (
                "nodes",
                vec![tnode(TS1), tnode(TS2), tnode(TS3), tnode(TS4)],
            ),
            (
                "versions",
                vec![
                    tversion("kept", TS2, T_ORIG, "2020-01-01", None),
                    tversion("gone", TS3, T_OVERTIME, "2020-01-01", None),
                ],
            ),
            (
                "passages",
                vec![tpassage("kept", T_ORIG), tpassage("gone", T_OVERTIME)],
            ),
            ("edges", vec![special_rule("e", TS1, TS4)]),
        ],
    )
    .await;
    let nodes = &st["assigned"]["nodes"];
    let erase = |ty: &str, id: &Value| json!({"targets": [{"type": ty, "id": id}], "reason": "r"});
    for body in [
        erase("node", &nodes[TS1]),
        erase("node", &nodes[TS2]),
        erase("version", &st["assigned"]["versions"]["gone"]),
    ] {
        alice.post("/v1/db/law/erase", &body).await.ok(200);
    }
    for who in [&reader, &alice] {
        let r = changes(who, "from_tx=0").await;
        for erased in [TS1, TS2] {
            assert!(!r.to_string().contains(erased), "{erased}: {r}");
            let about = rows(&r, "node", &nodes[erased]);
            assert_eq!(about.len(), 2, "{erased}: {r}");
            assert!(about.iter().all(|c| c["uri"].is_null()), "{erased}: {r}");
        }
        for kept in [TS3, TS4] {
            let about = rows(&r, "node", &nodes[kept]);
            assert_eq!(about.len(), 1, "{kept}: {r}");
            assert_eq!(about[0]["uri"], kept, "{r}");
        }
    }
    server.shutdown().await;
}
