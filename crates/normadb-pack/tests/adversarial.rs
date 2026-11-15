//! Adversarial and limit-edge inputs to the pack parser, validator, hash and
//! change classifier.
//!
//! Every input here is untrusted TOML text. Each one must either parse into
//! a valid [`DomainPack`] or fail with a `NormaError` whose code is
//! `invalid_request`; nothing may panic, overflow the stack or hang.

#![expect(
    clippy::cast_possible_truncation,
    reason = "the test PRNG narrows a value already reduced modulo a usize bound"
)]
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use std::cell::Cell;
use std::fmt::Write as _;
use std::panic::{self, AssertUnwindSafe};
use std::sync::Once;

use common::{assert_rejects, edit, CLINICAL, LEGAL, MINIMAL};
use normadb_pack::{canonical_json, classify_pack_change, pack_hash, DomainPack};
use normadb_types::ErrorCode;

thread_local! {
    static QUIET: Cell<bool> = const { Cell::new(false) };
}

fn guarded(f: impl FnOnce()) -> Option<String> {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        let prev = panic::take_hook();
        panic::set_hook(Box::new(move |info| {
            if !QUIET.with(Cell::get) {
                prev(info);
            }
        }));
    });
    QUIET.with(|q| q.set(true));
    let r = panic::catch_unwind(AssertUnwindSafe(f));
    QUIET.with(|q| q.set(false));
    r.err().map(|e| {
        e.downcast_ref::<String>()
            .cloned()
            .or_else(|| e.downcast_ref::<&str>().map(|s| (*s).to_string()))
            .unwrap_or_else(|| "<non-string panic>".into())
    })
}

/// Runs every entry point over `text`: it must not panic, and any error must
/// be `invalid_request`. Returns whether the pack parsed.
fn exercise(text: &str) -> bool {
    let check = |r: normadb_types::Result<()>| {
        if let Err(e) = r {
            assert_eq!(e.code(), ErrorCode::InvalidRequest, "{e:?}");
        }
    };
    check(pack_hash(text).map(|_| ()));
    check(canonical_json(text).map(|_| ()));
    match DomainPack::parse(text) {
        Ok(p) => {
            let _ = (p.id(), p.version(), p.storage_path(), p.known_flags_mask());
            for name in ["", "section", "overrules", "disputed", "reverify_needed"] {
                let _ = p.node_kind_by_name(name);
                let _ = p.edge_kind_by_name(name);
                let _ = p.flag_mask(name);
                let _ = p.supersession(name);
            }
            for id in [0u16, 1, 12, u16::MAX] {
                let _ = p.edge_kind_by_id(id);
                let _ = p.is_negative_kind_id(id);
            }
            for bit in [0u8, 8, 31, 32, 255] {
                let _ = p.flag_name_by_bit(bit);
            }
            assert!(matches!(
                classify_pack_change(&p, &p),
                Ok(normadb_pack::PackChangeResult::Online)
            ));
            for other in [MINIMAL, LEGAL, CLINICAL] {
                let o = DomainPack::parse(other).unwrap();
                let _ = classify_pack_change(&p, &o);
                let _ = classify_pack_change(&o, &p);
            }
            true
        }
        Err(e) => {
            assert_eq!(e.code(), ErrorCode::InvalidRequest, "{e:?}");
            false
        }
    }
}

fn no_panic(what: &str, text: &str) -> bool {
    let mut ok = false;
    let r = guarded(|| ok = exercise(text));
    assert!(r.is_none(), "{what}: panicked: {}", r.unwrap_or_default());
    ok
}

/// `SplitMix64`.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    fn below(&mut self, n: usize) -> usize {
        if n == 0 {
            0
        } else {
            (self.next() % n as u64) as usize
        }
    }
}

#[test]
fn malformed_toml_is_rejected() {
    for (i, text) in [
        "",
        "\u{0}",
        "[",
        "]",
        "[pack",
        "[[node_kind]",
        "a = ",
        "= 1",
        "a = \"unterminated",
        "a = '''never closed",
        "a = \"\\q\"",
        "a = \"\\uD800\"",
        "a = \"\\U00110000\"",
        "a = 1\na = 2",
        "[pack]\n[pack]",
        "a = 0x",
        "a = 1_",
        "a = 99999999999999999999999",
        "a = 1e99999",
        "a = nan\n[pack]",
        "a = [1, \"x\"",
        "a = {",
        "a = { b = 1, }",
        "a.b = 1\na = 2",
        "\u{feff}[pack]",
        "a = \"\u{1}\"",
        "a = 1979-13-45T25:61:61Z",
        "\r\r\r",
        "#\u{7f}",
        "[a]\nb=1\n[a.b]",
    ]
    .iter()
    .enumerate()
    {
        assert!(!no_panic(&format!("case {i}"), text), "case {i} parsed");
    }
}

#[test]
fn deeply_nested_documents_never_overflow_the_stack() {
    std::thread::Builder::new()
        .stack_size(2 << 20)
        .spawn(|| {
            for depth in [64usize, 200, 1_000, 10_000, 100_000] {
                let arrays = format!("a = {}1{}", "[".repeat(depth), "]".repeat(depth));
                no_panic(&format!("arrays {depth}"), &arrays);
                let inline = format!("a = {}1{}", "{b = ".repeat(depth), "}".repeat(depth));
                no_panic(&format!("inline tables {depth}"), &inline);
                let dotted = format!("{} = 1", vec!["a"; depth].join("."));
                no_panic(&format!("dotted keys {depth}"), &dotted);
                let header = format!("[{}]\nx = 1", vec!["a"; depth].join("."));
                no_panic(&format!("table header {depth}"), &header);
                let aot = format!("[[{}]]\nx = 1", vec!["a"; depth].join("."));
                no_panic(&format!("array of tables {depth}"), &aot);
                let in_pack = format!("{MINIMAL}\n[deep]\n{dotted}\n");
                assert!(!no_panic(&format!("pack + dotted {depth}"), &in_pack));
            }
        })
        .unwrap()
        .join()
        .unwrap();
}

#[test]
fn random_text_mutations_never_panic() {
    let bases = [MINIMAL, LEGAL, CLINICAL];
    let alphabet: Vec<char> =
        "[]{}=\"',.#\n \t\\0123456789-_+eExXabcz\u{0}\u{7f}\u{feff}é\u{10ffff}"
            .chars()
            .collect();
    let mut rng = Rng(0x9ACC_0001);
    for it in 0..1_500 {
        let base = bases[it % bases.len()];
        let mut chars: Vec<char> = base.chars().collect();
        let edits = 1 + rng.below(4);
        for _ in 0..edits {
            let at = rng.below(chars.len());
            match rng.below(4) {
                0 => chars[at] = alphabet[rng.below(alphabet.len())],
                1 => {
                    chars.remove(at);
                }
                2 => chars.insert(at, alphabet[rng.below(alphabet.len())]),
                _ => {
                    let start = chars[..at]
                        .iter()
                        .rposition(|&c| c == '\n')
                        .map_or(0, |p| p + 1);
                    let end = chars[at..]
                        .iter()
                        .position(|&c| c == '\n')
                        .map_or(chars.len(), |p| at + p + 1);
                    let line: Vec<char> = chars[start..end].to_vec();
                    chars.splice(end..end, line);
                }
            }
        }
        let text: String = chars.into_iter().collect();
        no_panic(&format!("mutation {it}"), &text);
    }
}

#[test]
fn line_level_mutations_never_panic() {
    let mut rng = Rng(0x9ACC_0002);
    for base in [MINIMAL, LEGAL, CLINICAL] {
        let lines: Vec<&str> = base.lines().collect();
        for i in 0..lines.len() {
            let mut dropped = lines.clone();
            dropped.remove(i);
            no_panic(&format!("drop line {i}"), &dropped.join("\n"));
            let mut dup = lines.clone();
            dup.insert(i, lines[i]);
            no_panic(&format!("dup line {i}"), &dup.join("\n"));
            let j = rng.below(lines.len());
            let mut swapped = lines.clone();
            swapped.swap(i, j);
            no_panic(&format!("swap {i} {j}"), &swapped.join("\n"));
        }
    }
}

#[test]
fn huge_empty_and_hostile_strings_are_rejected_cleanly() {
    let huge = "a".repeat(1 << 20);
    for (what, from, to) in [
        ("empty id", "id = \"mini\"", "id = \"\""),
        ("huge id", "id = \"mini\"", &*format!("id = \"{huge}\"")),
        ("control id", "id = \"mini\"", "id = \"mi\\u0000ni\""),
        ("unicode id", "id = \"mini\"", "id = \"mïni\""),
        ("uppercase id", "id = \"mini\"", "id = \"Mini\""),
        ("empty version", "version = \"0.1.0\"", "version = \"\""),
        (
            "version overflow",
            "version = \"0.1.0\"",
            "version = \"99999999999999999999.0.0\"",
        ),
        ("bad format", "normadb = \"0.1\"", "normadb = \"0.2\""),
        ("empty node kind", "name = \"section\"", "name = \"\""),
        (
            "65-char node kind",
            "name = \"section\"",
            &*format!("name = \"{}\"", "s".repeat(65)),
        ),
        ("dash in name", "name = \"section\"", "name = \"sec-tion\""),
        ("tab in name", "name = \"section\"", "name = \"sec\\ttion\""),
        ("leading digit", "name = \"section\"", "name = \"1section\""),
        (
            "null in flag",
            "name = \"disputed\"",
            "name = \"dis\\u0000puted\"",
        ),
        ("emoji tier", "name = \"machine\"", "name = \"🤖\""),
    ] {
        let text = edit(MINIMAL, from, to);
        assert!(!no_panic(what, &text), "{what} parsed");
    }
    let v = edit(
        MINIMAL,
        "version = \"0.1.0\"",
        &format!("version = \"1.0.0-{huge}\""),
    );
    assert!(no_panic("huge version", &v));
    let ok = format!(
        "{MINIMAL}\n[[flag]]\nname = \"{}\"\nbit = 9\n",
        "d".repeat(64)
    );
    assert!(no_panic("64-char flag", &ok));
}

#[test]
fn invalid_regexes_are_rejected() {
    let base = format!(
        "{MINIMAL}\n[[pattern]]\nname = \"p\"\nregex = \"REGEX\"\n\n[[analyzer]]\nname = \"an\"\ntokenizer = \"unicode_v1\"\natomic = [\"p\"]\n"
    );
    let long = "a".repeat(1025);
    let nested = format!("{}a{}", "(".repeat(500), ")".repeat(500));
    let counted = "a{1000}{1000}{1000}".to_string();
    for re in [
        "",
        "(",
        ")",
        "[",
        "a**",
        "(?P<>a)",
        "\\\\",
        "a*",
        "(?m)^a",
        "(?=a)",
        "(a)\\\\1",
        "\\\\p{NotAClass}",
        &long,
        &nested,
        &counted,
        "[z-a]",
        "a{2,1}",
        "\\\\x{110000}",
    ] {
        let text = base.replace("REGEX", re);
        no_panic(&format!("regex {re:.40}"), &text);
    }
    assert_rejects(&base.replace("REGEX", "("), "not valid RE2");
    assert_rejects(&base.replace("REGEX", &long), "1025 bytes");
}

/// A pack with `n` node kinds and `e` edge kinds, generated.
fn generated(n: usize, e: usize, edge_id: impl Fn(usize) -> u64) -> String {
    let mut s = String::from("[pack]\nid = \"gen\"\nversion = \"1.0.0\"\nnormadb = \"0.1\"\n\n");
    for i in 0..n {
        let _ = write!(
            s,
            "[[node_kind]]\nname = \"k{i}\"\nclass = \"entity\"\nauthority = 0\n\n"
        );
    }
    for i in 0..e {
        let _ = write!(
            s,
            "[[edge_kind]]\nname = \"e{i}\"\nid = {}\nfrom = [\"k0\"]\nto = [\"class:entity\"]\n\n",
            edge_id(i)
        );
    }
    s
}

#[test]
fn edge_kind_ids_and_counts_at_their_limits() {
    for (id, ok) in [(1u64, true), (u64::from(u16::MAX), true)] {
        assert_eq!(no_panic(&format!("id {id}"), &generated(1, 1, |_| id)), ok);
    }
    for id in ["65536", "-1", "1.5", "\"1\"", "99999999999999999999"] {
        let text = generated(1, 1, |_| 7).replace("id = 7", &format!("id = {id}"));
        assert!(!no_panic(&format!("id {id}"), &text), "id {id} parsed");
    }
    assert_rejects(&generated(1, 2, |_| 5), "duplicate edge kind id");
    let dup_name = generated(1, 2, |i| i as u64 + 1).replace("name = \"e1\"", "name = \"e0\"");
    assert_rejects(&dup_name, "duplicate edge_kind name");
    let dup_node = generated(2, 0, |_| 1).replace("name = \"k1\"", "name = \"k0\"");
    assert_rejects(&dup_node, "duplicate node_kind name");
}

#[test]
fn maximum_node_and_edge_kind_counts() {
    let t = std::time::Instant::now();
    let max_edges = generated(1, normadb_pack::schema::MAX_EDGE_KINDS, |i| i as u64 + 1);
    assert!(no_panic_parse_only("max edge kinds", &max_edges));
    let too_many_nodes = generated(normadb_pack::schema::MAX_NODE_KINDS + 1, 0, |_| 1);
    let err = DomainPack::parse(&too_many_nodes).unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidRequest);
    assert!(
        err.details()
            .iter()
            .any(|d| d.message.contains("node kinds declared")),
        "{err:?}"
    );
    assert!(
        t.elapsed() < std::time::Duration::from_secs(120),
        "limit packs took {:?}",
        t.elapsed()
    );
}

/// Parse only (the change classifier over 65k kinds is not the point).
fn no_panic_parse_only(what: &str, text: &str) -> bool {
    let mut ok = false;
    let r = guarded(|| ok = DomainPack::parse(text).is_ok());
    assert!(r.is_none(), "{what}: panicked: {}", r.unwrap_or_default());
    ok
}

#[test]
fn flag_limits() {
    let flags = |bits: &[i64]| {
        let mut s = MINIMAL.replace("[[flag]]\nname = \"disputed\"\nbit = 8\n", "");
        for (i, b) in bits.iter().enumerate() {
            let _ = write!(s, "\n[[flag]]\nname = \"f{i}\"\nbit = {b}\n");
        }
        s.replace("set_flag = \"disputed\"", "set_flag = \"reverify_needed\"")
    };
    let all: Vec<i64> = (8..=31).collect();
    assert!(no_panic("24 flags", &flags(&all)));
    let p = DomainPack::parse(&flags(&all)).unwrap();
    assert_eq!(p.known_flags_mask(), 0xFFFF_FF01);
    let mut too_many = all;
    too_many.push(7);
    assert_rejects(&flags(&too_many), "flags declared");
    for bad in [0i64, 7, 32, 255] {
        assert!(
            !no_panic(&format!("bit {bad}"), &flags(&[bad])),
            "bit {bad}"
        );
    }
    for bad in [256i64, -1, i64::MAX] {
        assert!(
            !no_panic(&format!("bit {bad}"), &flags(&[bad])),
            "bit {bad}"
        );
    }
    assert_rejects(&flags(&[9, 9]), "duplicate flag bit");
    let reserved = flags(&[9]).replace("name = \"f0\"", "name = \"reverify_needed\"");
    assert_rejects(&reserved, "built in");
}

#[test]
fn vector_space_and_lexical_limits() {
    let spaces = |n: usize, dim: &str, clip: &str, metric: &str| {
        let mut s = MINIMAL.to_string();
        for i in 0..n {
            let _ = write!(
                s,
                "\n[[vector_space]]\nname = \"v{i}\"\ndim = {dim}\nmetric = \"{metric}\"\nclip = {clip}\n"
            );
        }
        s
    };
    let have = DomainPack::parse(MINIMAL)
        .unwrap()
        .definition()
        .vector_space
        .len();
    let room = normadb_pack::schema::MAX_VECTOR_SPACES - have;
    let ok = spaces(room, "8", "1.0", "dot");
    assert!(no_panic("8 spaces", &ok));
    assert_rejects(
        &spaces(room + 1, "8", "1.0", "dot"),
        "vector spaces declared",
    );
    for (dim, clip, metric) in [
        ("7", "1.0", "dot"),
        ("8193", "1.0", "dot"),
        ("0", "1.0", "dot"),
        ("4294967296", "1.0", "dot"),
        ("-8", "1.0", "dot"),
        ("8", "0.0", "dot"),
        ("8", "-1.0", "dot"),
        ("8", "nan", "dot"),
        ("8", "inf", "dot"),
        ("8", "1e300", "dot"),
        ("8", "\"auto\"", "dot"),
        ("8", "\"bogus\"", "cosine"),
        ("8", "1.0", "hamming"),
    ] {
        assert!(
            !no_panic(
                &format!("dim {dim} clip {clip} {metric}"),
                &spaces(1, dim, clip, metric)
            ),
            "dim {dim} clip {clip} {metric} parsed"
        );
    }
    no_panic("auto clip cosine", &spaces(1, "8192", "\"auto\"", "cosine"));
}

#[test]
fn negative_categories_and_severity_labels() {
    for (cat, ok) in [
        ("63", true),
        ("64", false),
        ("255", false),
        ("256", false),
        ("-1", false),
    ] {
        let text = edit(MINIMAL, "category = 0", &format!("category = {cat}"));
        assert_eq!(
            no_panic(&format!("category {cat}"), &text),
            ok,
            "category {cat}"
        );
    }
    for key in ["256", "-1", "01", "", "x", "1.5", " 1"] {
        let text = edit(
            MINIMAL,
            "severity_labels = { \"255\" = \"overruled\" }",
            &format!("severity_labels = {{ \"{key}\" = \"overruled\" }}"),
        );
        assert!(!no_panic(&format!("label {key:?}"), &text), "label {key:?}");
    }
}

#[test]
fn tier_limits() {
    for rank in ["0", "255", "256", "-1"] {
        let text = edit(MINIMAL, "rank = 10", &format!("rank = {rank}"));
        no_panic(&format!("rank {rank}"), &text);
    }
    assert_rejects(
        &edit(MINIMAL, "rank = 10", "rank = 30"),
        "duplicate tier rank",
    );
    assert!(!no_panic(
        "rank 256",
        &edit(MINIMAL, "rank = 10", "rank = 256")
    ));
}

#[test]
fn supersession_and_evolution_edge_cases() {
    let base = DomainPack::parse(MINIMAL).unwrap();
    let with_supersession = edit(
        MINIMAL,
        "class = \"authority\"\nauthority = 80",
        "class = \"authority\"\nauthority = 80\nsupersession = false",
    );
    let sup = DomainPack::parse(&with_supersession).unwrap();
    {
        for (a, b) in [(&base, &sup), (&sup, &base)] {
            let err = classify_pack_change(a, b).unwrap_err();
            assert_eq!(err.code(), ErrorCode::PackChangeForbidden);
            assert!(err
                .details()
                .iter()
                .any(|d| d.message.contains("supersession")));
        }
    }
    let legal = DomainPack::parse(LEGAL).unwrap();
    let clinical = DomainPack::parse(CLINICAL).unwrap();
    for (a, b) in [(&legal, &clinical), (&clinical, &legal), (&base, &legal)] {
        let err = classify_pack_change(a, b).unwrap_err();
        assert_eq!(err.code(), ErrorCode::PackChangeForbidden);
        assert!(!err.details().is_empty());
    }
    for changed in [
        edit(MINIMAL, "id = 3\n", "id = 4\n"),
        MINIMAL.replace("uses_term", "uses_terms"),
        MINIMAL.replace("\"disputed\"", "\"contested\""),
    ] {
        let changed = DomainPack::parse(&changed).unwrap();
        assert!(classify_pack_change(&base, &changed).is_err());
    }
    let added = DomainPack::parse(&format!(
        "{MINIMAL}\n[[node_kind]]\nname = \"extra\"\nclass = \"entity\"\nauthority = 1\n"
    ))
    .unwrap();
    assert!(classify_pack_change(&base, &added).is_ok());
}

/// `serde-deny-unknown-fields`: every table of the pack schema, including
/// the inline `select` and `steps` tables, rejects a key it does not know,
/// so a misspelt setting is a schema error rather than silently ignored.
#[test]
fn every_table_rejects_unknown_keys() {
    const BOGUS: &str = "bogus_key_zz = 1";
    let reject = |what: &str, text: &str| {
        let err = DomainPack::parse(text).expect_err(what);
        assert_eq!(err.code(), ErrorCode::InvalidRequest, "{what}");
        assert!(
            err.message().contains("unknown field"),
            "{what}: {}",
            err.message()
        );
    };
    assert!(DomainPack::parse(CLINICAL).is_ok());

    reject("root", &format!("{BOGUS}\n{CLINICAL}"));

    let mut headers: Vec<&str> = Vec::new();
    for line in CLINICAL.lines() {
        let line = line.trim();
        if line.starts_with('[') && !headers.contains(&line) {
            headers.push(line);
        }
    }
    assert!(headers.len() >= 20, "fixture covers every section");
    for header in headers {
        let text = CLINICAL.replacen(&format!("{header}\n"), &format!("{header}\n{BOGUS}\n"), 1);
        assert_ne!(text, CLINICAL, "{header}");
        reject(header, &text);
    }

    for (what, from) in [("select", "select = { "), ("steps", "steps = [{ ")] {
        let text = CLINICAL.replacen(from, &format!("{from}{BOGUS}, "), 1);
        assert_ne!(text, CLINICAL, "{what}");
        reject(what, &text);
    }

    let text = CLINICAL.replacen("[[invariant]]\n", &format!("[[invariant]]\n{BOGUS}\n"), 1);
    reject("invariant", &text);
}
