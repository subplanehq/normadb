//! The pack hash ignores comments, whitespace, key order and table style.

mod common;

use common::{CLINICAL, LEGAL, MINIMAL};
use normadb_pack::{canonical_json, pack_hash, DomainPack};
use normadb_types::Sha256;

fn interleave_comments(text: &str) -> String {
    text.lines()
        .map(|l| {
            if l.trim().is_empty() {
                format!("# full-line note\n{l}")
            } else {
                format!("# full-line note\n{l} # trailing note")
            }
        })
        .collect::<Vec<_>>()
        .join("\n")
}

#[test]
fn comments_and_whitespace_do_not_matter() {
    for text in [LEGAL, CLINICAL, MINIMAL] {
        let h = pack_hash(text).unwrap();
        let annotated = interleave_comments(text);
        assert_ne!(annotated, text);
        assert_eq!(pack_hash(&annotated).unwrap(), h);

        let spaced: String = text
            .lines()
            .map(|l| format!("   {}   ", l.replace(" = ", "    =    ")))
            .collect::<Vec<_>>()
            .join("\n\n");
        assert_eq!(pack_hash(&spaced).unwrap(), h);

        let crlf = text.replace('\n', "\r\n");
        assert_eq!(pack_hash(&crlf).unwrap(), h);

        let commented = format!("# leading comment\n{text}\n# trailing comment\n");
        assert_eq!(pack_hash(&commented).unwrap(), h);
        assert_eq!(DomainPack::parse(&commented).unwrap().hash(), h);
    }
}

#[test]
fn key_order_and_table_style_do_not_matter() {
    let a = r#"
[pack]
id = "x"
version = "1.0.0"
normadb = "0.1"

[[node_kind]]
name = "a"
class = "entity"
authority = 1

[bm25]
k1_milli = 1000
b_milli = 500
"#;
    let b = r#"
bm25 = { b_milli = 500, k1_milli = 1000 }
node_kind = [ { authority = 1, class = "entity", name = "a" } ]

[pack]
normadb = "0.1"
version = "1.0.0"
id = "x"
"#;
    let c = r#"
[pack]
"id" = 'x'
version = """1.0.0"""
normadb = "0.1"
[bm25]
b_milli = 0x1F4
k1_milli = 1_000
[[node_kind]]
class = "entity"
name = "a"
authority = +1
"#;
    let h = pack_hash(a).unwrap();
    assert_eq!(pack_hash(b).unwrap(), h);
    assert_eq!(pack_hash(c).unwrap(), h);
    assert_eq!(DomainPack::parse(b).unwrap().hash(), h);
    assert_eq!(
        canonical_json(a).unwrap(),
        r#"{"bm25":{"b_milli":500,"k1_milli":1000},"node_kind":[{"authority":1,"class":"entity","name":"a"}],"pack":{"id":"x","normadb":"0.1","version":"1.0.0"}}"#
    );
    assert_eq!(h, Sha256::digest(canonical_json(a).unwrap().as_bytes()));
}

#[test]
fn content_changes_change_the_hash() {
    let h = pack_hash(LEGAL).unwrap();
    let changed = LEGAL.replacen("authority = 80", "authority = 81", 1);
    assert_ne!(pack_hash(&changed).unwrap(), h);
    let a = "x = [1, 2]";
    let b = "x = [2, 1]";
    assert_ne!(pack_hash(a).unwrap(), pack_hash(b).unwrap());
    assert_eq!(
        pack_hash("x = 0.5").unwrap(),
        pack_hash("x = 5e-1").unwrap()
    );
}

#[test]
fn reference_pack_hashes_are_stable() {
    for text in [LEGAL, CLINICAL] {
        let p = DomainPack::parse(text).unwrap();
        assert_eq!(p.hash(), pack_hash(text).unwrap());
        assert_eq!(p.hash(), pack_hash(text).unwrap());
    }
}
