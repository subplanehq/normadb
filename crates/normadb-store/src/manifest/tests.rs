use bytes::Bytes;
use normadb_types::jcs;
use root::{ManifestRoot, SegmentListRef};

use super::*;

fn parse(bytes: &[u8]) -> Result<Manifest> {
    let root = ManifestRoot::from_bytes(bytes)?;
    assert!(root.lists.is_empty(), "the root names segment lists");
    Ok(root.manifest)
}

fn successor(next: &Manifest, prev: &Manifest, prev_sha256: Sha256) -> Result<()> {
    next.validate_self()?;
    prev.validate_self()?;
    next.validate_link(prev, prev_sha256)
}

/// A minimal valid manifest for tests.
pub(crate) fn sample(tx: u64, prev: Option<Sha256>) -> Manifest {
    let db_id = DbId::parse("6f1c2d3e-4f50-4a6b-8c7d-9e0f1a2b3c4d").unwrap();
    let pack_sha = Sha256::digest(b"pack");
    Manifest {
        format: MANIFEST_FORMAT,
        db_id,
        tx: Tx::new(tx).unwrap(),
        prev_sha256: prev,
        committed_at: TimestampUs(1_765_500_000_000_000 + i64::try_from(tx).unwrap()),
        writer: WriterInfo {
            epoch: 1,
            id: "committer-test".into(),
        },
        kind: if tx == 1 {
            CommitKind::Create
        } else {
            CommitKind::Ingest
        },
        batches: vec![],
        pack: PackRef {
            id: "legal".into(),
            version: "1.0.0".into(),
            sha256: pack_sha,
            path: format!("packs/{}.toml", pack_sha.to_hex()),
        },
        layout_epoch: LayoutEpoch::MIN,
        next: NextIds::default(),
        settings: DbSettings::default(),
        lexical_stats: BTreeMap::new(),
        segments: vec![],
        wal: vec![],
        prev_drop_tx: None,
        summary: CommitSummary::default(),
    }
}

#[test]
fn spec_example_round_trips() {
    let h = |c: char| c.to_string().repeat(64);
    let text = format!(
        r#"{{
  "format": 1,
  "db_id": "6f1c2d3e-4f50-4a6b-8c7d-9e0f1a2b3c4d",
  "tx": 42,
  "prev_sha256": "{a}",
  "committed_at": 1765500000000000,
  "writer": {{"epoch": 3, "id": "committer-eu-1"}},
  "kind": "ingest",
  "batches": ["01JF0000000000000000000000"],
  "pack": {{"id": "legal", "version": "1.2.0", "sha256": "{c}",
       "path": "packs/{c}.toml"}},
  "layout_epoch": 2,
  "next": {{"node_id": 100001, "version_id": 250001, "edge_id": 900001,
       "mention_id": 40001, "review_id": 7001, "acl_set_id": 13,
       "segment_id": 162}},
  "settings": {{"retention_secs": 2592000, "grace_secs": 259200,
           "state_history": "forever", "hidden_context": "silent"}},
  "lexical_stats": {{"body": {{"docs": 1200000, "total_len": 96000000}}}},
  "segments": [
{{
  "id": "00000000000000a1",
  "level": 0,
  "tx_min": 42, "tx_max": 42,
  "rows": {{"nodes": 120, "versions": 4000, "passages": 9000, "edges": 15000}},
  "ids": {{"node": [99881, 100000], "version": [246001, 250000],
          "edge": [885001, 900000]}},
  "zone": {{"min_valid_from": 7305, "max_valid_to": 2147483647,
           "min_asserted_at": 7330, "has_undated": false,
           "scopes": ["sa"]}},
  "canonical": [
    {{"table": "versions", "format": "parquet",
     "path": "segments/00000000000000a1/canonical/versions.parquet",
     "rows": 4000, "size": 181234, "sha256": "{d}"}}
  ],
  "index": [
    {{"name": "rows",
     "path": "segments/00000000000000a1/index/e2/rows.nrmx",
     "size": 40960, "sha256": "{e}"}}
  ],
  "patch": null
}}
  ],
  "summary": {{"added": {{"versions": 4000, "edges": 15000}},
          "state_changes": 12, "triggered": 3}}
}}"#,
        a = h('a'),
        c = h('c'),
        d = h('d'),
        e = h('e'),
    );
    let m = parse(text.as_bytes()).unwrap();
    assert_eq!(m.tx.get(), 42);
    assert_eq!(m.writer.epoch, 3);
    assert_eq!(m.next.segment_id, 162);
    let seg = &m.segments[0];
    assert_eq!(seg.zone.min_valid_from, Some(Day(7305)));
    assert_eq!(seg.zone.max_valid_to, Some(normadb_types::DAY_MAX));
    assert_eq!(seg.zone.min_asserted_at, Some(Day(7330)));
    assert!(!seg.zone.has_undated);
    assert_eq!(seg.ids.node, Some([99881, 100000]));
    assert_eq!(m.files().count(), 2);
    m.validate_self().unwrap();
    let bytes = m.to_canonical_bytes().unwrap();
    let back = parse(&bytes).unwrap();
    assert_eq!(back, m);
    assert_eq!(back.to_canonical_bytes().unwrap(), bytes);
    let s = String::from_utf8(bytes).unwrap();
    assert!(s.starts_with(r#"{"batches":["01JF0000000000000000000000"],"committed_at":"#));
    assert!(s.contains(
        r#""zone":{"has_undated":false,"max_valid_to":2147483647,"min_asserted_at":7330,"min_valid_from":7305,"scopes":["sa"]}"#
    ));
    assert!(s.contains(r#""patch":null"#));
    assert!(m.segment(SegmentId::new(0xa1).unwrap()).is_some());
}

#[test]
fn unknown_fields_are_rejected() {
    let mut v = serde_json::to_value(sample(1, None)).unwrap();
    v["surprise"] = serde_json::json!(1);
    let bytes = serde_json::to_vec(&v).unwrap();
    assert_eq!(
        parse(&bytes).unwrap_err().code(),
        normadb_types::ErrorCode::Corrupt
    );
}

#[test]
fn successor_rules() {
    let m1 = sample(1, None);
    let h1 = m1.sha256().unwrap();
    let good = sample(2, Some(h1));
    successor(&good, &m1, h1).unwrap();

    let mut bad = good.clone();
    bad.prev_sha256 = Some(Sha256::digest(b"other"));
    assert!(successor(&bad, &m1, h1).is_err());

    let mut bad = good.clone();
    bad.committed_at = TimestampUs(0);
    assert!(successor(&bad, &m1, h1).is_err());

    let mut prev = m1.clone();
    prev.writer.epoch = 5;
    let hp = prev.sha256().unwrap();
    let mut bad = good.clone();
    bad.prev_sha256 = Some(hp);
    let err = successor(&bad, &prev, hp).unwrap_err();
    assert!(err.message().contains("writer.epoch"), "{err}");

    let mut bad = good.clone();
    bad.tx = Tx::new(3).unwrap();
    assert!(successor(&bad, &m1, h1).is_err());

    let mut prev = m1.clone();
    prev.next.edge_id = 10;
    let hp = prev.sha256().unwrap();
    let mut bad = good.clone();
    bad.prev_sha256 = Some(hp);
    let err = successor(&bad, &prev, hp).unwrap_err();
    assert!(err.message().contains("next.edge_id"), "{err}");

    let mut bad = good;
    bad.db_id = DbId::generate();
    assert!(successor(&bad, &m1, h1).is_err());

    let mut bad = sample(1, Some(h1));
    assert!(bad.validate_self().is_err());
    bad.prev_sha256 = None;
    bad.format = 5;
    assert!(bad.validate_self().is_err());
    bad.format = 0;
    assert!(bad.validate_self().is_err());
}

fn wal_entry(id: u64, tx: u64, patch: bool) -> WalEntry {
    let sid = SegmentId::new(id).unwrap();
    WalEntry {
        id: sid,
        tx: Tx::new(tx).unwrap(),
        rows: SegmentRowCounts {
            nodes: 1,
            versions: 2,
            passages: 4,
            edges: 3,
        },
        ids: SegmentIdRanges {
            node: Some([100_001, 100_001]),
            version: Some([250_001, 250_002]),
            edge: None,
            added_vectors: None,
        },
        zone: SegmentZoneMap::default(),
        data: CanonicalFileRef {
            table: "wal".into(),
            format: "parquet".into(),
            path: crate::layout::wal_path(sid),
            rows: 14,
            size: 4820,
            sha256: Sha256::digest(&id.to_be_bytes()),
        },
        delta_patch: patch.then(|| WalPatchRef {
            path: crate::layout::wal_patch_path(sid),
            size: 512,
            sha256: Sha256::digest(b"patch"),
        }),
    }
}

#[test]
fn format_2_wal_and_prev_drop_tx() {
    let mut m = sample(43, Some(Sha256::digest(b"prev")));
    m.next.segment_id = 0xa4;
    m.wal = vec![wal_entry(0xa2, 42, false), wal_entry(0xa3, 43, true)];
    m.prev_drop_tx = Some(Tx::new(30).unwrap());
    m.validate_self().unwrap();
    let files: Vec<String> = m.files().map(|f| f.path).collect();
    assert_eq!(
        files,
        [
            "wal/00000000000000a2.parquet",
            "wal/00000000000000a3.parquet",
            "wal/00000000000000a3.patch.nrmx"
        ]
    );
    let bytes = m.to_canonical_bytes().unwrap();
    let text = std::str::from_utf8(&bytes).unwrap();
    assert!(text.contains(r#""format":4"#));
    assert!(text.contains(r#""prev_drop_tx":30"#));
    assert!(text.contains(r#""delta_patch":null"#));
    assert_eq!(parse(&bytes).unwrap(), m);
    assert!(m.wal_entry(SegmentId::new(0xa3).unwrap()).is_some());
    assert!(m.wal_entry(SegmentId::new(0xa1).unwrap()).is_none());

    let empty = sample(2, Some(Sha256::digest(b"p")));
    let text = String::from_utf8(empty.to_canonical_bytes().unwrap()).unwrap();
    assert!(!text.contains("\"wal\"") && !text.contains("prev_drop_tx"));

    let mut bad = m.clone();
    bad.wal.swap(0, 1);
    assert!(bad.validate_self().is_err());
    let mut bad = m.clone();
    bad.prev_drop_tx = Some(Tx::new(43).unwrap());
    assert!(bad.validate_self().is_err());
    let mut bad = m.clone();
    bad.next.segment_id = 0xa3;
    assert!(bad.validate_self().is_err());
    let mut bad = m.clone();
    bad.wal[1].tx = Tx::new(44).unwrap();
    assert!(bad.validate_self().is_err());
    let mut bad = m.clone();
    bad.wal[0].tx = Tx::new(43).unwrap();
    bad.wal[1].tx = Tx::new(42).unwrap();
    assert!(bad.validate_self().is_err());
    let mut bad = m.clone();
    bad.segments.push(SegmentEntry {
        id: SegmentId::new(0xa2).unwrap(),
        level: 0,
        tx_min: Tx::MIN,
        tx_max: Tx::MIN,
        rows: SegmentRowCounts::default(),
        ids: SegmentIdRanges::default(),
        zone: SegmentZoneMap::default(),
        canonical: vec![],
        index: vec![],
        patch: None,
        digests: None,
    });
    let err = bad.validate_self().unwrap_err();
    assert!(err.message().contains("reuses a segment id"), "{err}");
    let mut bad = m;
    bad.format = MANIFEST_FORMAT_V1;
    assert!(bad.validate_self().is_err());
}

#[test]
fn unknown_format_is_corrupt() {
    let mut v = serde_json::to_value(sample(1, None)).unwrap();
    v["format"] = serde_json::json!(5);
    let m = parse(&serde_json::to_vec(&v).unwrap()).unwrap();
    assert_eq!(
        m.validate_self().unwrap_err().code(),
        normadb_types::ErrorCode::Corrupt
    );
}

#[test]
fn v1_manifests_still_read() {
    let mut v1 = sample(1, None);
    v1.format = MANIFEST_FORMAT_V1;
    let bytes = v1.to_canonical_bytes().unwrap();
    let back = parse(&bytes).unwrap();
    back.validate_self().unwrap();
    assert!(back.wal.is_empty() && back.prev_drop_tx.is_none());
    let h1 = back.sha256().unwrap();

    let mut v1b = sample(2, Some(h1));
    v1b.format = MANIFEST_FORMAT_V1;
    successor(&v1b, &back, h1).unwrap();

    let mut v2 = sample(2, Some(h1));
    assert!(successor(&v2, &back, h1).is_err());
    v2.prev_drop_tx = Manifest::successor_prev_drop_tx(&back, false);
    assert_eq!(v2.prev_drop_tx, Some(Tx::MIN));
    successor(&v2, &back, h1).unwrap();

    let h2 = v2.sha256().unwrap();
    let mut back_to_v1 = sample(3, Some(h2));
    back_to_v1.format = MANIFEST_FORMAT_V1;
    assert!(successor(&back_to_v1, &v2, h2).is_err());
}

#[test]
fn format_3_follows_format_2_and_never_precedes_it() {
    let mut v2 = sample(1, None);
    v2.format = MANIFEST_FORMAT_V2;
    v2.validate_self().unwrap();
    let h2 = v2.sha256().unwrap();
    let mut v3 = sample(2, Some(h2));
    v3.format = MANIFEST_FORMAT_V3;
    v3.prev_drop_tx = Manifest::successor_prev_drop_tx(&v2, false);
    successor(&v3, &v2, h2).unwrap();

    let h3 = v3.sha256().unwrap();
    let mut back_to_v2 = sample(3, Some(h3));
    back_to_v2.format = MANIFEST_FORMAT_V2;
    back_to_v2.prev_drop_tx = v3.prev_drop_tx;
    let err = successor(&back_to_v2, &v3, h3).unwrap_err();
    assert!(
        err.message().contains("format 2 cannot follow format 3"),
        "{err}"
    );
}

#[test]
fn prev_drop_tx_follows_drops() {
    let seg = |id: u64, patch: Option<u64>| SegmentEntry {
        id: SegmentId::new(id).unwrap(),
        level: 0,
        tx_min: Tx::MIN,
        tx_max: Tx::MIN,
        rows: SegmentRowCounts::default(),
        ids: SegmentIdRanges::default(),
        zone: SegmentZoneMap::default(),
        canonical: vec![],
        index: vec![IndexFileRef {
            name: "rows".into(),
            path: format!("segments/{id:016x}/index/e1/rows.nrmx"),
            size: 1,
            sha256: Sha256::digest(b"r"),
        }],
        patch: patch.map(|t| PatchFileRef {
            tx: Tx::new(t).unwrap(),
            path: format!("patches/{id:016x}/{t:020}.nrmx"),
            size: 1,
            sha256: Sha256::digest(b"p"),
        }),
        digests: None,
    };
    let mut a = sample(5, Some(Sha256::digest(b"4")));
    a.next.segment_id = 10;
    a.segments = vec![seg(1, None)];
    a.prev_drop_tx = Some(Tx::new(3).unwrap());
    let ha = a.sha256().unwrap();

    let mut b = sample(6, Some(ha));
    b.next.segment_id = 10;
    b.segments = vec![seg(1, None), seg(2, None)];
    assert!(!b.drops_files_from(&a));
    b.prev_drop_tx = Manifest::successor_prev_drop_tx(&a, false);
    assert_eq!(b.prev_drop_tx, Some(Tx::new(3).unwrap()));
    successor(&b, &a, ha).unwrap();
    let hb = b.sha256().unwrap();

    let mut c = sample(7, Some(hb));
    c.next.segment_id = 10;
    c.segments = vec![seg(1, Some(7)), seg(2, None)];
    assert!(!c.drops_files_from(&b));
    c.prev_drop_tx = b.prev_drop_tx;
    let hc = c.sha256().unwrap();

    let mut d = sample(8, Some(hc));
    d.next.segment_id = 10;
    d.segments = vec![seg(1, Some(8)), seg(2, None)];
    assert!(d.drops_files_from(&c));
    d.prev_drop_tx = c.prev_drop_tx;
    let hd = d.sha256().unwrap();

    let mut e = sample(9, Some(hd));
    e.next.segment_id = 10;
    e.segments = d.segments.clone();
    e.prev_drop_tx = Manifest::successor_prev_drop_tx(&d, true);
    assert_eq!(e.prev_drop_tx, Some(Tx::new(8).unwrap()));
    successor(&e, &d, hd).unwrap();

    let mut bad = e;
    bad.prev_drop_tx = Some(Tx::new(2).unwrap());
    assert!(successor(&bad, &d, hd).is_err());
    bad.prev_drop_tx = None;
    assert!(successor(&bad, &d, hd).is_err());
}

#[test]
fn segments_must_be_sorted() {
    let mut m = sample(1, None);
    m.next.segment_id = 10;
    let seg = |id: u64| SegmentEntry {
        id: SegmentId::new(id).unwrap(),
        level: 0,
        tx_min: Tx::MIN,
        tx_max: Tx::MIN,
        rows: SegmentRowCounts::default(),
        ids: SegmentIdRanges::default(),
        zone: SegmentZoneMap::default(),
        canonical: vec![],
        index: vec![],
        patch: None,
        digests: None,
    };
    m.segments = vec![seg(1), seg(3)];
    m.validate_self().unwrap();
    m.segments = vec![seg(3), seg(1)];
    assert!(m.validate_self().is_err());
    m.segments = vec![seg(3), seg(3)];
    assert!(m.validate_self().is_err());
    m.segments = vec![seg(10)];
    assert!(m.validate_self().is_err());
}

fn zone(min_asserted_at: Option<Day>, has_undated: bool) -> SegmentZoneMap {
    SegmentZoneMap {
        min_valid_from: Some(Day(7305)),
        max_valid_to: Some(normadb_types::DAY_MAX),
        min_asserted_at,
        has_undated,
        scopes: vec!["sa".into()],
    }
}

#[test]
fn zone_map_serializes_asserted_fields() {
    let z = zone(Some(Day(7330)), false);
    let bytes = jcs::to_jcs_bytes(&z).unwrap();
    assert_eq!(
        std::str::from_utf8(&bytes).unwrap(),
        r#"{"has_undated":false,"max_valid_to":2147483647,"min_asserted_at":7330,"min_valid_from":7305,"scopes":["sa"]}"#
    );
    let back: SegmentZoneMap = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(back, z);

    let z = zone(None, true);
    let bytes = jcs::to_jcs_bytes(&z).unwrap();
    assert_eq!(
        std::str::from_utf8(&bytes).unwrap(),
        r#"{"has_undated":true,"max_valid_to":2147483647,"min_asserted_at":null,"min_valid_from":7305,"scopes":["sa"]}"#
    );
    let back: SegmentZoneMap = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(back, z);

    for missing in ["min_asserted_at", "has_undated"] {
        let mut v = serde_json::to_value(zone(Some(Day(1)), false)).unwrap();
        v.as_object_mut().unwrap().remove(missing);
        assert!(
            serde_json::from_value::<SegmentZoneMap>(v).is_err(),
            "{missing} must be required"
        );
    }
    let mut v = serde_json::to_value(zone(None, false)).unwrap();
    v["max_asserted_at"] = serde_json::json!(9);
    assert!(serde_json::from_value::<SegmentZoneMap>(v).is_err());
}

#[test]
fn manifest_hash_covers_asserted_fields() {
    let mut m = sample(1, None);
    m.next.segment_id = 2;
    m.segments.push(SegmentEntry {
        id: SegmentId::new(1).unwrap(),
        level: 0,
        tx_min: Tx::MIN,
        tx_max: Tx::MIN,
        rows: SegmentRowCounts::default(),
        ids: SegmentIdRanges::default(),
        zone: zone(Some(Day(7330)), false),
        canonical: vec![],
        index: vec![],
        patch: None,
        digests: None,
    });
    m.validate_self().unwrap();
    let bytes = m.to_canonical_bytes().unwrap();
    let back = parse(&bytes).unwrap();
    assert_eq!(back, m);
    assert_eq!(back.to_canonical_bytes().unwrap(), bytes);
    let h = m.sha256().unwrap();

    let mut other = m.clone();
    other.segments[0].zone.has_undated = true;
    assert_ne!(other.sha256().unwrap(), h);
    let mut other = m.clone();
    other.segments[0].zone.min_asserted_at = None;
    assert_ne!(other.sha256().unwrap(), h);
}

#[test]
fn cutoff_pruning_rules() {
    let a = Day(7330);
    for z in [
        zone(None, false),
        zone(Some(Day(9000)), false),
        zone(None, true),
    ] {
        assert!(z.may_match_cutoff(None, false));
        assert!(z.may_match_cutoff(None, true));
    }
    assert!(zone(None, false).may_match_cutoff(Some(a), true));
    assert!(zone(Some(Day(9000)), false).may_match_cutoff(Some(a), true));
    assert!(zone(None, true).may_match_cutoff(Some(a), false));
    assert!(zone(Some(Day(9000)), true).may_match_cutoff(Some(a), false));
    assert!(!zone(None, false).may_match_cutoff(Some(a), false));
    assert!(!zone(None, false).may_match_cutoff(Some(normadb_types::DAY_MAX), false));
    assert!(!zone(Some(Day(7331)), false).may_match_cutoff(Some(a), false));
    assert!(zone(Some(a), false).may_match_cutoff(Some(a), false));
    assert!(zone(Some(Day(7000)), false).may_match_cutoff(Some(a), false));
    assert!(!SegmentZoneMap::default().may_match_cutoff(Some(a), false));
}

fn listed_segment(id: u64) -> SegmentEntry {
    SegmentEntry {
        id: SegmentId::new(id).unwrap(),
        level: 0,
        tx_min: Tx::MIN,
        tx_max: Tx::MIN,
        rows: SegmentRowCounts::default(),
        ids: SegmentIdRanges::default(),
        zone: SegmentZoneMap::default(),
        canonical: vec![],
        index: vec![IndexFileRef {
            name: "rows".into(),
            path: format!("segments/{id:016x}/index/e1/rows.nrmx"),
            size: 1,
            sha256: Sha256::digest(b"r"),
        }],
        patch: None,
        digests: Some(FileRef::new(
            format!("segments/{id:016x}/digests/e1.bin"),
            1,
            Sha256::digest(b"d"),
        )),
    }
}

fn listed(tx: u64, count: u64) -> Manifest {
    let mut m = sample(tx, (tx > 1).then(|| Sha256::digest(b"prev")));
    m.next.segment_id = 1_000;
    m.segments = (1..=count).map(listed_segment).collect();
    m
}

fn reassemble(root_bytes: &[u8], lists: &[(SegmentListRef, Bytes)]) -> Manifest {
    let root = ManifestRoot::from_bytes(root_bytes).unwrap();
    let entries: Vec<_> = root
        .lists
        .iter()
        .map(|r| {
            let (_, b) = lists.iter().find(|(l, _)| l == r).unwrap();
            root::decode_list(r, b).unwrap()
        })
        .collect();
    root.assemble(&entries)
}

#[test]
fn format_4_keeps_full_segment_lists_outside_the_root() {
    let m = listed(1, 2 * root::SEGMENT_LIST_CHUNK as u64 + 2);
    let p = prepared::PreparedManifest::new(m.clone()).unwrap();
    assert_eq!(p.lists().len(), 2);
    let lists: Vec<_> = p.new_lists().map(|(l, b)| (*l, b.clone())).collect();
    assert_eq!(lists.len(), 2);
    assert_eq!(reassemble(p.bytes(), &lists), m);
    assert_eq!(
        p.bytes().as_ref(),
        m.to_canonical_bytes().unwrap().as_slice()
    );
    assert_eq!(p.sha256(), m.sha256().unwrap());
    assert!(!ManifestRoot::from_bytes(p.bytes())
        .unwrap()
        .lists
        .is_empty());
    for (l, b) in &lists {
        assert_eq!(l.file().path, crate::layout::list_path(&Sha256::digest(b)));
    }

    let mut v3 = m;
    v3.format = MANIFEST_FORMAT_V3;
    for s in &mut v3.segments {
        s.digests = None;
    }
    let p3 = prepared::PreparedManifest::new(v3.clone()).unwrap();
    assert!(p3.lists().is_empty());
    assert_eq!(parse(p3.bytes()).unwrap(), v3);
}

#[test]
fn a_commit_encodes_only_the_segment_lists_it_changes() {
    let chunk = root::SEGMENT_LIST_CHUNK as u64;
    let a = listed(1, 3 * chunk + 1);
    let pa = prepared::PreparedManifest::new(a.clone()).unwrap();

    let mut b = listed(2, 3 * chunk + 3);
    b.prev_sha256 = Some(pa.sha256());
    let pb = prepared::PreparedManifest::after(b.clone(), &a, &pa.lists()).unwrap();
    assert_eq!(pb.new_lists().count(), 0, "appends touch only the root");
    assert_eq!(pb.lists(), pa.lists());
    assert_eq!(
        pb.bytes(),
        prepared::PreparedManifest::new(b.clone()).unwrap().bytes()
    );
    assert!(!b.drops_files_from(&a));

    let mut c = b.clone();
    c.tx = Tx::new(3).unwrap();
    c.segments[usize::try_from(chunk).unwrap() + 5].zone.scopes = vec!["sa".into()];
    let pc = prepared::PreparedManifest::after(c.clone(), &b, &pb.lists()).unwrap();
    let fresh: Vec<_> = pc.new_lists().map(|(l, _)| *l).collect();
    assert_eq!(fresh.len(), 1);
    assert_eq!(pc.lists()[0], pb.lists()[0]);
    assert_eq!(pc.lists()[1], fresh[0]);
    assert_eq!(pc.lists()[2], pb.lists()[2]);
    assert_eq!(
        pc.bytes(),
        prepared::PreparedManifest::new(c.clone()).unwrap().bytes()
    );
    assert!(c.drops_files_from(&b), "a replaced list is dropped");

    let mut d = c.clone();
    d.tx = Tx::new(4).unwrap();
    d.segments.truncate(usize::try_from(2 * chunk).unwrap());
    assert!(d.drops_files_from(&c));
}

#[test]
fn roots_must_split_segments_canonically() {
    let chunk = root::SEGMENT_LIST_CHUNK as u64;
    let m = listed(1, chunk);
    let inline = serde_json::to_vec(&m).unwrap();
    let err = ManifestRoot::from_bytes(&inline).unwrap_err();
    assert!(err.message().contains("full lists"), "{err}");

    let mut v3 = listed(1, 1);
    v3.format = MANIFEST_FORMAT_V3;
    v3.segments[0].digests = None;
    let mut value: serde_json::Value =
        serde_json::from_slice(&v3.to_canonical_bytes().unwrap()).unwrap();
    value["segment_lists"] = serde_json::json!([{
        "segments": chunk,
        "size": 1,
        "sha256": Sha256::digest(b"x").to_hex(),
    }]);
    let err = ManifestRoot::from_bytes(&serde_json::to_vec(&value).unwrap()).unwrap_err();
    assert!(err.message().contains("full lists"), "{err}");

    let mut digested = listed(1, 1);
    digested.format = MANIFEST_FORMAT_V3;
    let err = digested.validate_self().unwrap_err();
    assert!(err.message().contains("block digests"), "{err}");
}
