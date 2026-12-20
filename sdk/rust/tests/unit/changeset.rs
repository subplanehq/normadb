use normadb_client::{
    byte_len, char_span, chunk_paragraphs, chunk_paragraphs_with, chunk_text, find_span,
    validate_span, ChangeSet, ErrorKind, InputEdge, InputMention, InputPassage, InputReview,
    InputSpan, InputState, InputStateChange, InputVector, InputVersion, ItemRef, MutateRequest,
    MutateVersion, PatchField, StatePatchSet, TargetId,
};
use serde_json::json;

use crate::src;

fn tier() -> InputState {
    InputState::tier("machine")
}

#[test]
fn utf8_span_helpers() {
    let ascii = "termination notice";
    assert!(validate_span(ascii, 0, 11).is_ok());
    assert!(validate_span(ascii, 0, 19)
        .unwrap_err()
        .contains("ends past"));
    assert!(validate_span(ascii, 18, 0).is_ok(), "empty span at the end");
    let arabic = "قانون العمل";
    assert_eq!(arabic.len(), 21);
    assert!(validate_span(arabic, 1, 4)
        .unwrap_err()
        .contains("byte_start 1"));
    assert_eq!(char_span(arabic, 6, 5), Some((11, 10)));
    let emoji = "ok 👍🏽 done";
    let (s, l) = find_span(emoji, "👍🏽").unwrap();
    assert_eq!((s, l), (3, 8));
    for bad in 4..7 {
        assert!(validate_span(emoji, bad, 1).is_err(), "inside at {bad}");
    }
    assert_eq!(byte_len(emoji), u32::try_from(emoji.len()).unwrap());
}

#[test]
fn refs_are_assigned_and_unique() {
    let mut cs = ChangeSet::new("alice").producer_version("2.0");
    assert!(cs.is_empty());
    let v1 = cs
        .version("/a", "x", src(), tier())
        .unwrap()
        .variant("en")
        .title("A")
        .attr("k", "v")
        .reference();
    let v2 = cs
        .version("/b", "y", src(), tier())
        .unwrap()
        .with_ref("mine")
        .unwrap()
        .reference();
    let v3 = cs.version("/c", "z", src(), tier()).unwrap().reference();
    assert_eq!(
        (v1.as_str(), v2.as_str(), v3.as_str()),
        ("~v1", "mine", "~v3")
    );
    let e = cs
        .version("/d", "w", src(), tier())
        .unwrap()
        .with_ref("mine")
        .unwrap_err();
    assert!(e.has_rule("duplicate_ref"), "{e}");
    assert_eq!(e.code(), "invalid_request");
    assert_eq!(e.kind(), ErrorKind::Validation);
    let e1 = cs
        .edge(InputEdge::new("cites", "/a", "/b", src(), tier()))
        .unwrap();
    assert_eq!(e1.to_string(), "~e5");
    let mine = InputEdge::new("cites", "/a", "/b", src(), tier()).with_ref("cites-1");
    cs.edge(mine.clone()).unwrap();
    assert!(cs.edge(mine).unwrap_err().has_rule("duplicate_ref"));
    for reserved in [
        cs.version("/z", "z", src(), tier())
            .unwrap()
            .with_ref("~v9")
            .err()
            .unwrap(),
        cs.edge(InputEdge::new("cites", "/a", "/b", src(), tier()).with_ref("~e1"))
            .unwrap_err(),
        cs.mention(InputMention {
            reference: Some("~m".into()),
            ..InputMention::new(v1.item(), 0, 1, "x", src())
        })
        .unwrap_err(),
    ] {
        assert_eq!(
            (reserved.code(), reserved.param()),
            ("invalid_request", Some("ref"))
        );
    }
    let m1 = cs
        .mention(InputMention::new(v1.item(), 0, 1, "x", src()))
        .unwrap();
    assert_eq!(m1.as_str(), "~m7");
    let r = cs.request();
    assert_eq!(r.producer.as_deref(), Some("alice"));
    assert_eq!(r.producer_version.as_deref(), Some("2.0"));
    assert_eq!(r.versions[0].version.variant.as_deref(), Some("en"));
    assert_eq!(r.versions.len(), 5, "a rejected rename keeps the row");
    assert_eq!(
        serde_json::to_value(v1.span(0, 1)).unwrap(),
        json!({"version": {"ref": "~v1"}, "byte_start": 0, "byte_len": 1})
    );
}

#[test]
fn spans_are_checked_on_character_boundaries_k4() {
    let text = "قانون العمل";
    let mut cs = ChangeSet::new("alice");
    let entry = cs.version("/s", text, src(), tier()).unwrap();
    let e = entry
        .passages([normadb_client::InlinePassage::span(1, 2)])
        .unwrap_err();
    assert_eq!(e.rule(), Some("K4"));
    assert_eq!(e.code(), "invariant_violation");
    assert!(e.to_string().contains("character boundary"), "{e}");
    let v = cs.request().versions[0].version.reference.clone().unwrap();
    let v = ItemRef::local(v);
    cs.passage(InputPassage::new(v.clone(), 0, 0, byte_len(text)))
        .unwrap();
    let e = cs
        .passage(InputPassage::new(v.clone(), 1, 0, 99))
        .unwrap_err();
    assert!(e.to_string().contains("ends past"), "{e}");
    let e = cs
        .mention(InputMention::new(v, 1, 2, "x", src()))
        .unwrap_err();
    assert_eq!(e.rule(), Some("K4"));
    let mut ev = ChangeSet::new("alice");
    let entry = ev.version("/s", text, src(), tier()).unwrap();
    let own = entry.reference();
    assert!(entry.evidence(own.span(0, 1)).is_err());
    assert_eq!(cs.request().passages.len(), 1);
}

#[test]
fn forward_refs_are_checked_by_validate() {
    let mut cs = ChangeSet::new("alice");
    cs.passage(InputPassage::new(ItemRef::local("later"), 0, 1, 1))
        .unwrap();
    let e = cs.validate().unwrap_err();
    assert!(e.has_rule("unknown_ref"), "{e}");
    assert_eq!(e.code(), "invalid_request");
    cs.version("/t", "ab", src(), tier())
        .unwrap()
        .with_ref("later")
        .unwrap();
    cs.validate().unwrap();

    let mut bad = ChangeSet::new("alice");
    bad.passage(InputPassage::new(ItemRef::local("emoji"), 0, 1, 1))
        .unwrap();
    bad.version("/e", "👍", src(), tier())
        .unwrap()
        .with_ref("emoji")
        .unwrap();
    let e = bad.validate().unwrap_err();
    assert_eq!(e.rule(), Some("K4"), "{e}");
    assert!(
        ChangeSet::new("alice").validate().is_err(),
        "an empty set adds no row"
    );
}

#[test]
fn void_version_rules_k15() {
    let st = tier().valid_from("2023-01-01").asserted_at("2022-11-15");
    let mut cs = ChangeSet::new("alice");
    let v = cs
        .void_version("/r", src(), st.clone())
        .unwrap()
        .reference();
    let e = cs
        .passage(InputPassage::new(v.item(), 0, 0, 0))
        .unwrap_err();
    assert_eq!(e.rule(), Some("K15"), "{e}");
    let e = cs
        .void_version("/r2", src(), st.clone())
        .unwrap()
        .passages(chunk_paragraphs("text"))
        .unwrap_err();
    assert_eq!(e.rule(), Some("K15"));
    let e = cs
        .void_version("/r3", src(), st.clone())
        .unwrap()
        .evidence(InputSpan::new(ItemRef::id(5), 0, 1))
        .unwrap_err();
    assert_eq!(e.rule(), Some("K15"));
    let mut with_text = InputVersion::void("/r", src(), st);
    with_text.text = Some("repealed".into());
    let e = ChangeSet::try_from(MutateRequest {
        versions: vec![MutateVersion::from(with_text)],
        ..MutateRequest::default()
    })
    .unwrap_err();
    assert_eq!(e.rule(), Some("K15"));
}

#[test]
fn edge_rules_k14_and_days() {
    let mut cs = ChangeSet::new("alice");
    let e = |st: InputState| InputEdge::new("invalidates", "/j", "/s", src(), st);
    let err = cs
        .edge(e(tier()
            .asserted_at("2024-01-01")
            .end_asserted_at("2024-06-01")))
        .unwrap_err();
    assert_eq!(err.rule(), Some("K14"));
    assert!(err.to_string().contains("finite valid_to"), "{err}");
    let err = cs
        .edge(e(tier()
            .valid_to("2024-10-01")
            .asserted_at("2024-09-01")
            .end_asserted_at("2024-08-01")))
        .unwrap_err();
    assert!(err.to_string().contains("before asserted_at"), "{err}");
    let err = cs.edge(e(tier().valid_from("2024/01/01"))).unwrap_err();
    assert!(err.to_string().contains("YYYY-MM-DD"), "{err}");
    assert_eq!((err.rule(), err.code()), (Some("day"), "invalid_request"));
    cs.edge(e(tier()
        .valid_from("2019-01-01")
        .valid_to("2020-01-01")
        .asserted_at("2019-01-01")
        .end_asserted_at("2019-12-15")))
        .unwrap();
    let err = cs
        .version("/s", "t", src(), tier().end_asserted_at("2020-01-01"))
        .err()
        .unwrap();
    assert!(err.to_string().contains("edges only"), "{err}");

    let err = cs
        .state_change(InputStateChange::new(
            TargetId::version(1),
            StatePatchSet {
                end_asserted_at: "2025-01-01".into(),
                ..Default::default()
            },
        ))
        .unwrap_err();
    assert!(err.to_string().contains("edges only"), "{err}");
    let err = cs
        .state_change(InputStateChange::new(
            TargetId::edge(1),
            StatePatchSet {
                valid_to: PatchField::Null,
                end_asserted_at: "2025-01-01".into(),
                ..Default::default()
            },
        ))
        .unwrap_err();
    assert_eq!(err.rule(), Some("K14"));
}

#[test]
fn correction_note_rules_k13() {
    let mut cs = ChangeSet::new("alice");
    let set = || StatePatchSet {
        valid_to: "2023-01-01".into(),
        ..Default::default()
    };
    let e = cs
        .correction(TargetId::version(1), set(), "   ")
        .unwrap_err();
    assert_eq!(e.rule(), Some("K13"));
    let mut c = InputStateChange::new(TargetId::version(1), set());
    c.correction = Some(String::new());
    assert_eq!(cs.state_change(c).unwrap_err().rule(), Some("K13"));
    cs.correction(TargetId::version(1), set(), "valid_to entered open")
        .unwrap();
    assert_eq!(cs.request().state_changes.len(), 1);
    assert_eq!(
        serde_json::to_value(&cs.request().state_changes[0]).unwrap(),
        json!({"target": {"type": "version", "id": 1}, "set": {"valid_to": "2023-01-01"},
            "correction": "valid_to entered open"})
    );
}

#[test]
fn other_rows_check_their_required_members() {
    let mut cs = ChangeSet::new("alice");
    assert!(cs.node("", "k", "us").is_err());
    assert!(cs
        .vector(InputVector::new(0, 0, "dense", vec![1.0]))
        .is_err());
    assert!(cs
        .vector(InputVector::new(1, 0, "dense", vec![f32::NAN]))
        .is_err());
    cs.vector(InputVector::new(1, 0, "dense", vec![1.0]))
        .unwrap();
    let mut both = InputReview::approve(TargetId::edge(3));
    both.target.reference = Some("e1".into());
    assert!(cs.review(both).is_err());
    cs.review(InputReview::approve(TargetId::edge(3))).unwrap();
    let e = cs
        .version("/s", "t", Default::default(), tier())
        .err()
        .unwrap();
    assert!(e.to_string().contains("source"), "{e}");
}

#[test]
fn try_from_revalidates_and_drops_the_body_key() {
    let req: MutateRequest = serde_json::from_value(json!({
        "producer": "alice", "idempotency_key": "k1",
        "nodes": [{"uri": "/s", "kind": "k", "scope": "us"}],
        "versions": [{"node": "/s", "text": "abc",
            "source": {"uri": "https://example.org", "producer": "alice"},
            "state": {"tier": "machine"}, "passages": [{"byte_start": 0, "byte_len": 3}]}],
        "passages": [{"version": {"ref": "~v1"}, "seq": 1, "byte_start": 1, "byte_len": 2}]
    }))
    .unwrap();
    let cs = ChangeSet::try_from(req.clone()).unwrap();
    assert_eq!(cs.request().idempotency_key, None);
    assert_eq!(
        cs.request().versions[0].version.reference.as_deref(),
        Some("~v1"),
        "a generated ref may come back through a saved draft"
    );
    let mut bad = req;
    bad.passages[0].byte_len = 9;
    assert_eq!(ChangeSet::try_from(bad).unwrap_err().rule(), Some("K4"));
}

#[test]
fn chunk_paragraphs_trims_and_splits_on_blank_lines() {
    let text = "  Première ligne\nseconde \n \n\n\tNext.\n\n";
    let p = chunk_paragraphs(text);
    let spans: Vec<(u32, u32)> = p
        .iter()
        .map(|x| (x.byte_start.unwrap(), x.byte_len.unwrap()))
        .collect();
    let texts: Vec<&str> = spans
        .iter()
        .map(|&(s, l)| &text[s as usize..(s + l) as usize])
        .collect();
    assert_eq!(texts, vec!["Première ligne\nseconde", "Next."]);
    assert!(chunk_paragraphs(" \n\n ").is_empty());
    let mut seen = Vec::new();
    let with = chunk_paragraphs_with(text, "dense", |t| {
        seen.push(t.to_owned());
        vec![byte_len(t) as f32]
    });
    assert_eq!(seen, texts);
    assert_eq!(with[1].vectors["dense"], vec![5.0]);
    let mut cs = ChangeSet::new("alice");
    cs.version("/s", text, src(), tier())
        .unwrap()
        .passages(p)
        .unwrap();
}

#[test]
fn chunk_text_covers_the_text_on_character_boundaries() {
    let text = "ab👍🏽cé";
    for max in 1..12 {
        let p = chunk_text(text, max);
        let mut at = 0u32;
        for x in &p {
            let (s, l) = (x.byte_start.unwrap(), x.byte_len.unwrap());
            assert_eq!(s, at, "contiguous at max {max}");
            assert!(validate_span(text, s, l).is_ok(), "max {max}: {s}+{l}");
            assert!(l as usize <= max.max(4), "max {max}");
            at = s + l;
        }
        assert_eq!(at, byte_len(text), "max {max}");
    }
    assert!(chunk_text("", 4).is_empty());
}
