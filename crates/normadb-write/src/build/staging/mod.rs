//! The batch input schema (spec 08 §6.2), upload parsers (spec 08 §6.1) and
//! the staging area of the object store (spec 03 §5).
//!
//! Every input record type rejects unknown fields. Uploads arrive as
//! newline-delimited JSON, an Arrow IPC stream or Parquet; columnar uploads
//! are converted row by row to the same JSON objects, with these rules:
//!
//! * a null cell is treated as an absent field (so a columnar upload cannot
//!   express `"valid_to": null` in a state change; use NDJSON for that);
//! * `date32` cells become ISO dates, timestamps become microseconds,
//!   binary cells become lowercase hex, maps become JSON objects and
//!   dictionary columns are decoded.
//!
//! Staged files live under `staging/<batch_id>/`:
//!
//! | File | Content |
//! |---|---|
//! | `meta.json` | [`BatchMetadata`] |
//! | `<table>.ndjson` | Normalised rows of one table |
//! | `<table>.<part>.ndjson` | Further uploads of the table, in part order |
//! | `built.json` | The [`CommitRequest`](crate::build::CommitRequest) of a built, uncommitted batch (for overlays) |

mod store;
mod types;
mod upload;
mod vectors;

pub use store::{
    load_batch_meta, load_built, load_staged_batch, save_batch_meta, save_built, save_staged_batch,
    save_upload_part, BUILT_FILE, META_FILE,
};
pub use types::{
    BatchMetadata, InputAcl, InputEdge, InputEdgeState, InputErasure, InputMention,
    InputMentionResolution, InputNode, InputPassage, InputRedirect, InputResolution, InputReview,
    InputSpan, InputState, InputStateChange, InputStatePatchSet, InputTable, InputVector,
    InputVersion, ItemRef, StagedBatch, TargetId, TargetRef,
};
pub use upload::{
    encode_ndjson, parse_arrow_stream, parse_ndjson, parse_parquet, parse_upload,
    record_batch_to_json, UploadFormat, CONTENT_TYPE_ARROW_STREAM, CONTENT_TYPE_NDJSON,
    CONTENT_TYPE_PARQUET,
};
pub use vectors::{decode_vector_base64, deserialize_vector, deserialize_vectors};

#[cfg(test)]
mod tests {
    use super::*;
    use normadb_types::{Lifecycle, TargetType};

    #[test]
    fn item_refs() {
        let r: ItemRef = serde_json::from_str(r#"{"ref":"v1"}"#).unwrap();
        assert_eq!(r, ItemRef::Ref("v1".into()));
        let r: ItemRef = serde_json::from_str(r#"{"id":7}"#).unwrap();
        assert_eq!(r, ItemRef::Id(7));
        assert!(serde_json::from_str::<ItemRef>(r#"{"id":7,"ref":"x"}"#).is_err());
        assert!(serde_json::from_str::<ItemRef>(r#"{}"#).is_err());
        assert!(serde_json::from_str::<ItemRef>(r#"{"id":7,"x":1}"#).is_err());
        assert_eq!(
            serde_json::to_string(&ItemRef::Id(7)).unwrap(),
            r#"{"id":7}"#
        );
        let t: TargetRef = serde_json::from_str(r#"{"type":"edge","ref":"e1"}"#).unwrap();
        assert_eq!(t.target_type, TargetType::Edge);
        assert_eq!(
            serde_json::to_string(&t).unwrap(),
            r#"{"type":"edge","ref":"e1"}"#
        );
    }

    #[test]
    fn patch_set_distinguishes_null_from_absent() {
        let s: InputStatePatchSet = serde_json::from_str(r#"{"valid_to":null}"#).unwrap();
        assert_eq!(s.valid_to, Some(None));
        assert_eq!(s.valid_from, None);
        let s: InputStatePatchSet = serde_json::from_str(r#"{"valid_to":"2020-01-01"}"#).unwrap();
        assert_eq!(s.valid_to, Some(Some("2020-01-01".into())));
        assert_eq!(
            serde_json::to_string(&s).unwrap(),
            r#"{"valid_to":"2020-01-01"}"#
        );
        let round: InputStatePatchSet = serde_json::from_str(
            &serde_json::to_string(&InputStatePatchSet {
                valid_to: Some(None),
                ..Default::default()
            })
            .unwrap(),
        )
        .unwrap();
        assert_eq!(round.valid_to, Some(None));
        assert!(serde_json::from_str::<InputStatePatchSet>(r#"{"bogus":1}"#).is_err());
    }

    #[test]
    fn state_defaults_and_unknown_fields() {
        let s: InputState = serde_json::from_str(r#"{"tier":"machine"}"#).unwrap();
        assert_eq!(s.lifecycle, Lifecycle::Proposed);
        assert!(s.flags.is_empty());
        assert_eq!(s.acl.allow, ["public"]);
        assert!(
            serde_json::from_str::<InputNode>(r#"{"uri":"/a","kind":"court","colour":"red"}"#)
                .is_err()
        );
    }

    #[test]
    fn tritemporal_input_fields() {
        use normadb_types::{Assertion, Day};
        let day = |s: &str| Assertion::known(Day::parse_iso(s).unwrap());
        let src = r#""source":{"uri":"u","producer":"p"}"#;

        let v: InputVersion =
            serde_json::from_str(&format!(r#"{{"node":"/a",{src},"state":{{"tier":"t"}}}}"#))
                .unwrap();
        assert!(!v.void && v.text.is_empty());
        assert!(v.state.asserted_at.is_unknown());
        let v: InputVersion = serde_json::from_str(&format!(
            r#"{{"node":"/a","void":true,{src},
                "state":{{"tier":"t","asserted_at":"2024-12-01"}}}}"#
        ))
        .unwrap();
        assert!(v.void);
        assert_eq!(v.state.asserted_at, day("2024-12-01"));
        let v: InputVersion = serde_json::from_str(&format!(
            r#"{{"node":"/a",{src},"state":{{"tier":"t","asserted_at":null}}}}"#
        ))
        .unwrap();
        assert!(v.state.asserted_at.is_unknown());
        for bad in [
            r#"{"tier":"t","end_asserted_at":"2024-01-01"}"#,
            r#"{"tier":"t","asserted_at":"2024-13-01"}"#,
        ] {
            assert!(serde_json::from_str::<InputState>(bad).is_err(), "{bad}");
        }

        let e: InputEdge = serde_json::from_str(&format!(
            r#"{{"kind":"k","src":"/a","dst":"/b",{src},
                "state":{{"tier":"t","asserted_at":"2020-01-01",
                          "valid_to":"2021-01-01","end_asserted_at":"2020-12-01"}}}}"#
        ))
        .unwrap();
        assert_eq!(e.state.asserted_at, day("2020-01-01"));
        assert_eq!(e.state.end_asserted_at, day("2020-12-01"));
        let e: InputEdgeState = serde_json::from_str(r#"{"tier":"t"}"#).unwrap();
        assert!(e.asserted_at.is_unknown() && e.end_asserted_at.is_unknown());

        let sc: InputStateChange =
            serde_json::from_str(r#"{"target":{"type":"version","id":3},"set":{"tier":"t"}}"#)
                .unwrap();
        assert_eq!(sc.set.asserted_at, None);
        assert_eq!(sc.set.end_asserted_at, None);
        assert_eq!(sc.correction, None);
        let sc: InputStateChange = serde_json::from_str(
            r#"{"target":{"type":"edge","id":3},"correction":"misdated",
                "set":{"asserted_at":null,"end_asserted_at":"2001-02-03"}}"#,
        )
        .unwrap();
        assert_eq!(sc.set.asserted_at, Some(Assertion::UNKNOWN));
        assert_eq!(sc.set.end_asserted_at, Some(day("2001-02-03")));
        assert_eq!(sc.correction.as_deref(), Some("misdated"));
        let json = serde_json::to_string(&sc).unwrap();
        assert!(json.contains(r#""asserted_at":null"#), "{json}");
        assert_eq!(serde_json::from_str::<InputStateChange>(&json).unwrap(), sc);
        let keep = InputStatePatchSet::default();
        assert_eq!(serde_json::to_string(&keep).unwrap(), "{}");
        assert!(serde_json::from_str::<InputStateChange>(
            r#"{"target":{"type":"version","id":3},"set":{},"note":"x"}"#
        )
        .is_err());
    }

    #[test]
    fn content_types() {
        assert_eq!(
            UploadFormat::from_content_type("Application/X-NDJSON; charset=utf-8").unwrap(),
            UploadFormat::Ndjson
        );
        assert!(UploadFormat::from_content_type("text/csv").is_err());
        assert_eq!(
            "state_changes".parse::<InputTable>().unwrap(),
            InputTable::StateChanges
        );
    }
}
