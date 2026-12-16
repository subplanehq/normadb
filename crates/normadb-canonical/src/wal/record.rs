use normadb_types::{Assertion, Day, Flags, MentionId, NodeId, TargetType, Tx};
use serde_json::Value;

use crate::error::{CanonicalError, Result};
use crate::rows::{
    AclSetRow, EdgeRow, EdgeStateRow, ErasureRow, MentionRow, MentionStateRow, NodeRow,
    NodeStateRow, PassageRow, ReviewRow, TextBlockRow, UriAliasRow, VersionRow, VersionStateRow,
    WithdrawalRow,
};
use crate::schema::{check_erasure_target, CREATED_BY_COLUMN, SCHEMA_VERSION};

use super::fields::{
    assertion_value, attrs_value, corrupt, invalid, source_value, span_value, strings_value,
    Fields, Obj,
};
use super::WalRecordType;

pub(super) trait WalRecord: Sized {
    const TYPE: WalRecordType;

    const HAS_CREATED_BY: bool = false;

    fn entity_id(&self) -> u64;

    fn batch_id(&self) -> &str {
        ""
    }

    fn text(&self) -> Option<&str> {
        None
    }

    fn payload(&self) -> Result<Value>;

    fn from_payload(f: &mut Fields, text: Option<String>) -> Result<Self>;
}

impl WalRecord for NodeRow {
    const TYPE: WalRecordType = WalRecordType::Node;

    fn entity_id(&self) -> u64 {
        u64::from(self.node_id.get())
    }

    fn payload(&self) -> Result<Value> {
        Ok(Obj::default()
            .put("node_id", self.node_id.get())
            .put("uri", self.uri.as_str())
            .put("kind", self.kind.as_str())
            .put("scope", self.scope.as_str())
            .put("attrs", attrs_value(&self.attrs))
            .put("created_tx", self.created_tx.get())
            .into_value())
    }

    fn from_payload(f: &mut Fields, _: Option<String>) -> Result<Self> {
        Ok(Self {
            node_id: f.node_id("node_id")?,
            uri: f.string("uri")?,
            kind: f.string("kind")?,
            scope: f.string("scope")?,
            attrs: f.attrs("attrs")?,
            created_tx: f.tx("created_tx")?,
        })
    }
}

impl WalRecord for UriAliasRow {
    const TYPE: WalRecordType = WalRecordType::UriAlias;

    fn entity_id(&self) -> u64 {
        u64::from(self.node_id.get())
    }

    fn payload(&self) -> Result<Value> {
        Ok(Obj::default()
            .put("uri", self.uri.as_str())
            .put("node_id", self.node_id.get())
            .put("created_tx", self.created_tx.get())
            .into_value())
    }

    fn from_payload(f: &mut Fields, _: Option<String>) -> Result<Self> {
        Ok(Self {
            uri: f.string("uri")?,
            node_id: f.node_id("node_id")?,
            created_tx: f.tx("created_tx")?,
        })
    }
}

impl WalRecord for NodeStateRow {
    const TYPE: WalRecordType = WalRecordType::NodeState;

    fn entity_id(&self) -> u64 {
        u64::from(self.node_id.get())
    }

    fn batch_id(&self) -> &str {
        &self.batch_id
    }

    fn payload(&self) -> Result<Value> {
        Ok(Obj::default()
            .put("node_id", self.node_id.get())
            .put("tx", self.tx.get())
            .put("redirect_to", self.redirect_to.map(NodeId::get))
            .put("batch_id", self.batch_id.as_str())
            .into_value())
    }

    fn from_payload(f: &mut Fields, _: Option<String>) -> Result<Self> {
        Ok(Self {
            node_id: f.node_id("node_id")?,
            tx: f.tx("tx")?,
            redirect_to: f.opt_node_id("redirect_to")?,
            batch_id: f.string("batch_id")?,
        })
    }
}

impl WalRecord for VersionRow {
    const TYPE: WalRecordType = WalRecordType::Version;

    const HAS_CREATED_BY: bool = true;

    fn entity_id(&self) -> u64 {
        self.version_id.get()
    }

    fn payload(&self) -> Result<Value> {
        Ok(Obj::default()
            .put("version_id", self.version_id.get())
            .put("node_id", self.node_id.get())
            .put("variant", self.variant.as_str())
            .put("title", self.title.as_deref())
            .put("text_len", self.text_len)
            .put("text_sha256", self.text_sha256.to_hex())
            .put("attrs", attrs_value(&self.attrs))
            .put(
                "evidence",
                Value::Array(self.evidence.iter().map(span_value).collect()),
            )
            .put("source", source_value(&self.source))
            .put("void", self.void)
            .put("created_tx", self.created_tx.get())
            .put(CREATED_BY_COLUMN, self.created_by.as_deref())
            .into_value())
    }

    fn from_payload(f: &mut Fields, _: Option<String>) -> Result<Self> {
        Ok(Self {
            version_id: f.version_id("version_id")?,
            node_id: f.node_id("node_id")?,
            variant: f.string("variant")?,
            title: f.opt_string("title")?,
            text_len: f.u32("text_len")?,
            text_sha256: f.sha256("text_sha256")?,
            attrs: f.attrs("attrs")?,
            evidence: f.spans("evidence")?,
            source: f.source("source")?,
            void: f.bool("void")?,
            created_tx: f.tx("created_tx")?,
            created_by: f.opt_string(CREATED_BY_COLUMN)?,
        })
    }
}

impl WalRecord for TextBlockRow {
    const TYPE: WalRecordType = WalRecordType::TextBlock;

    fn entity_id(&self) -> u64 {
        self.version_id.get()
    }

    fn text(&self) -> Option<&str> {
        Some(&self.text)
    }

    fn payload(&self) -> Result<Value> {
        Ok(Obj::default()
            .put("version_id", self.version_id.get())
            .put("block_no", self.block_no)
            .put("byte_offset", self.byte_offset)
            .into_value())
    }

    fn from_payload(f: &mut Fields, text: Option<String>) -> Result<Self> {
        Ok(Self {
            version_id: f.version_id("version_id")?,
            block_no: f.u32("block_no")?,
            byte_offset: f.u32("byte_offset")?,
            text: text.ok_or_else(|| corrupt("text_block: null text"))?,
        })
    }
}

fn item_state_payload(
    obj: Obj,
    tx: Tx,
    valid_from: Day,
    valid_to: Day,
    asserted_at: Assertion,
) -> Result<Obj> {
    Ok(obj
        .put("tx", tx.get())
        .put("valid_from", valid_from.0)
        .put("valid_to", valid_to.0)
        .put("asserted_at", assertion_value(asserted_at, "asserted_at")?))
}

impl WalRecord for VersionStateRow {
    const TYPE: WalRecordType = WalRecordType::VersionState;

    fn entity_id(&self) -> u64 {
        self.version_id.get()
    }

    fn batch_id(&self) -> &str {
        &self.batch_id
    }

    fn payload(&self) -> Result<Value> {
        let obj = Obj::default().put("version_id", self.version_id.get());
        Ok(item_state_payload(
            obj,
            self.tx,
            self.valid_from,
            self.valid_to,
            self.asserted_at,
        )?
        .put("lifecycle", self.lifecycle.as_str())
        .put("tier", self.tier.as_str())
        .put("flags", self.flags.bits())
        .put("acl_set_id", self.acl_set_id.get())
        .put("correction", self.correction.as_deref())
        .put("batch_id", self.batch_id.as_str())
        .put("state_note", self.state_note.as_deref())
        .into_value())
    }

    fn from_payload(f: &mut Fields, _: Option<String>) -> Result<Self> {
        Ok(Self {
            version_id: f.version_id("version_id")?,
            tx: f.tx("tx")?,
            valid_from: f.day("valid_from")?,
            valid_to: f.day("valid_to")?,
            asserted_at: f.assertion("asserted_at")?,
            lifecycle: f.lifecycle("lifecycle")?,
            tier: f.string("tier")?,
            flags: Flags(f.u32("flags")?),
            acl_set_id: f.acl_set_id("acl_set_id")?,
            correction: f.opt_string("correction")?,
            batch_id: f.string("batch_id")?,
            state_note: f.opt_string("state_note")?,
        })
    }
}

impl WalRecord for PassageRow {
    const TYPE: WalRecordType = WalRecordType::Passage;

    fn entity_id(&self) -> u64 {
        self.version_id.get()
    }

    fn payload(&self) -> Result<Value> {
        Ok(Obj::default()
            .put("version_id", self.version_id.get())
            .put("seq", self.seq)
            .put("byte_start", self.byte_start)
            .put("byte_len", self.byte_len)
            .into_value())
    }

    fn from_payload(f: &mut Fields, _: Option<String>) -> Result<Self> {
        Ok(Self {
            version_id: f.version_id("version_id")?,
            seq: f.u32("seq")?,
            byte_start: f.u32("byte_start")?,
            byte_len: f.u32("byte_len")?,
        })
    }
}

impl WalRecord for EdgeRow {
    const TYPE: WalRecordType = WalRecordType::Edge;

    const HAS_CREATED_BY: bool = true;

    fn entity_id(&self) -> u64 {
        self.edge_id.get()
    }

    fn payload(&self) -> Result<Value> {
        Ok(Obj::default()
            .put("edge_id", self.edge_id.get())
            .put("kind", self.kind.as_str())
            .put("src_node", self.src_node.get())
            .put("dst_node", self.dst_node.map(NodeId::get))
            .put("dst_mention", self.dst_mention.map(MentionId::get))
            .put("severity", self.severity)
            .put("evidence", self.evidence.as_ref().map(span_value))
            .put("target_span", self.target_span.as_ref().map(span_value))
            .put("attrs", attrs_value(&self.attrs))
            .put("source", source_value(&self.source))
            .put("created_tx", self.created_tx.get())
            .put(CREATED_BY_COLUMN, self.created_by.as_deref())
            .into_value())
    }

    fn from_payload(f: &mut Fields, _: Option<String>) -> Result<Self> {
        Ok(Self {
            edge_id: f.edge_id("edge_id")?,
            kind: f.string("kind")?,
            src_node: f.node_id("src_node")?,
            dst_node: f.opt_node_id("dst_node")?,
            dst_mention: f.opt_mention_id("dst_mention")?,
            severity: f.u8("severity")?,
            evidence: f.opt_span("evidence")?,
            target_span: f.opt_span("target_span")?,
            attrs: f.attrs("attrs")?,
            source: f.source("source")?,
            created_tx: f.tx("created_tx")?,
            created_by: f.opt_string(CREATED_BY_COLUMN)?,
        })
    }
}

impl WalRecord for EdgeStateRow {
    const TYPE: WalRecordType = WalRecordType::EdgeState;

    fn entity_id(&self) -> u64 {
        self.edge_id.get()
    }

    fn batch_id(&self) -> &str {
        &self.batch_id
    }

    fn payload(&self) -> Result<Value> {
        let obj = Obj::default().put("edge_id", self.edge_id.get());
        Ok(item_state_payload(
            obj,
            self.tx,
            self.valid_from,
            self.valid_to,
            self.asserted_at,
        )?
        .put(
            "end_asserted_at",
            assertion_value(self.end_asserted_at, "end_asserted_at")?,
        )
        .put("lifecycle", self.lifecycle.as_str())
        .put("tier", self.tier.as_str())
        .put("flags", self.flags.bits())
        .put("acl_set_id", self.acl_set_id.get())
        .put("correction", self.correction.as_deref())
        .put("batch_id", self.batch_id.as_str())
        .put("state_note", self.state_note.as_deref())
        .into_value())
    }

    fn from_payload(f: &mut Fields, _: Option<String>) -> Result<Self> {
        Ok(Self {
            edge_id: f.edge_id("edge_id")?,
            tx: f.tx("tx")?,
            valid_from: f.day("valid_from")?,
            valid_to: f.day("valid_to")?,
            asserted_at: f.assertion("asserted_at")?,
            end_asserted_at: f.assertion("end_asserted_at")?,
            lifecycle: f.lifecycle("lifecycle")?,
            tier: f.string("tier")?,
            flags: Flags(f.u32("flags")?),
            acl_set_id: f.acl_set_id("acl_set_id")?,
            correction: f.opt_string("correction")?,
            batch_id: f.string("batch_id")?,
            state_note: f.opt_string("state_note")?,
        })
    }
}

impl WalRecord for MentionRow {
    const TYPE: WalRecordType = WalRecordType::Mention;

    const HAS_CREATED_BY: bool = true;

    fn entity_id(&self) -> u64 {
        self.mention_id.get()
    }

    fn payload(&self) -> Result<Value> {
        Ok(Obj::default()
            .put("mention_id", self.mention_id.get())
            .put("span", span_value(&self.span))
            .put("surface", self.surface.as_str())
            .put("expected_kind", self.expected_kind.as_deref())
            .put("source", source_value(&self.source))
            .put("created_tx", self.created_tx.get())
            .put(CREATED_BY_COLUMN, self.created_by.as_deref())
            .into_value())
    }

    fn from_payload(f: &mut Fields, _: Option<String>) -> Result<Self> {
        Ok(Self {
            mention_id: f.mention_id("mention_id")?,
            span: f.span("span")?,
            surface: f.string("surface")?,
            expected_kind: f.opt_string("expected_kind")?,
            source: f.source("source")?,
            created_tx: f.tx("created_tx")?,
            created_by: f.opt_string(CREATED_BY_COLUMN)?,
        })
    }
}

impl WalRecord for MentionStateRow {
    const TYPE: WalRecordType = WalRecordType::MentionState;

    fn entity_id(&self) -> u64 {
        self.mention_id.get()
    }

    fn batch_id(&self) -> &str {
        &self.batch_id
    }

    fn payload(&self) -> Result<Value> {
        Ok(Obj::default()
            .put("mention_id", self.mention_id.get())
            .put("tx", self.tx.get())
            .put("node_id", self.node_id.map(NodeId::get))
            .put("lifecycle", self.lifecycle.as_str())
            .put("confidence", self.confidence)
            .put("batch_id", self.batch_id.as_str())
            .into_value())
    }

    fn from_payload(f: &mut Fields, _: Option<String>) -> Result<Self> {
        Ok(Self {
            mention_id: f.mention_id("mention_id")?,
            tx: f.tx("tx")?,
            node_id: f.opt_node_id("node_id")?,
            lifecycle: f.lifecycle("lifecycle")?,
            confidence: f.u16("confidence")?,
            batch_id: f.string("batch_id")?,
        })
    }
}

impl WalRecord for ReviewRow {
    const TYPE: WalRecordType = WalRecordType::Review;

    fn entity_id(&self) -> u64 {
        self.review_id.get()
    }

    fn payload(&self) -> Result<Value> {
        Ok(Obj::default()
            .put("review_id", self.review_id.get())
            .put("target_type", self.target_type.as_str())
            .put("target_id", self.target_id)
            .put("principal", self.principal.as_str())
            .put("principal_class", self.principal_class.as_str())
            .put("verdict", self.verdict.as_str())
            .put("tier", self.tier.as_deref())
            .put("note", self.note.as_deref())
            .put("tx", self.tx.get())
            .into_value())
    }

    fn from_payload(f: &mut Fields, _: Option<String>) -> Result<Self> {
        let review_id = f.review_id("review_id")?;
        let target_type = f.string("target_type")?;
        if !TargetType::V1.iter().any(|t| t.as_str() == target_type) {
            return Err(corrupt(format!(
                "review {review_id}: unknown target_type {target_type:?}"
            )));
        }
        Ok(Self {
            review_id,
            target_type,
            target_id: f.u64("target_id")?,
            principal: f.string("principal")?,
            principal_class: f.string("principal_class")?,
            verdict: f.string("verdict")?,
            tier: f.opt_string("tier")?,
            note: f.opt_string("note")?,
            tx: f.tx("tx")?,
        })
    }
}

fn check_sorted_distinct(labels: &[String], what: &str) -> std::result::Result<(), String> {
    if labels.windows(2).all(|w| w[0] < w[1]) {
        Ok(())
    } else {
        Err(format!("acl_set: {what} is not sorted and distinct"))
    }
}

impl WalRecord for AclSetRow {
    const TYPE: WalRecordType = WalRecordType::AclSet;

    fn entity_id(&self) -> u64 {
        u64::from(self.acl_set_id.get())
    }

    fn payload(&self) -> Result<Value> {
        check_sorted_distinct(&self.allow, "allow").map_err(invalid)?;
        check_sorted_distinct(&self.deny, "deny").map_err(invalid)?;
        Ok(Obj::default()
            .put("acl_set_id", self.acl_set_id.get())
            .put("allow", strings_value(&self.allow))
            .put("deny", strings_value(&self.deny))
            .put("created_tx", self.created_tx.get())
            .into_value())
    }

    fn from_payload(f: &mut Fields, _: Option<String>) -> Result<Self> {
        let row = Self {
            acl_set_id: f.acl_set_id("acl_set_id")?,
            allow: f.strings("allow")?,
            deny: f.strings("deny")?,
            created_tx: f.tx("created_tx")?,
        };
        check_sorted_distinct(&row.allow, "allow").map_err(corrupt)?;
        check_sorted_distinct(&row.deny, "deny").map_err(corrupt)?;
        Ok(row)
    }
}

impl WalRecord for ErasureRow {
    const TYPE: WalRecordType = WalRecordType::Erasure;

    fn entity_id(&self) -> u64 {
        self.target_id
    }

    fn payload(&self) -> Result<Value> {
        check_erasure_target(SCHEMA_VERSION, &self.target_type)
            .map_err(|e| CanonicalError::invalid(e.to_string()))?;
        Ok(Obj::default()
            .put("target_type", self.target_type.as_str())
            .put("target_id", self.target_id)
            .put("tx", self.tx.get())
            .put("reason", self.reason.as_str())
            .put("principal", self.principal.as_str())
            .into_value())
    }

    fn from_payload(f: &mut Fields, _: Option<String>) -> Result<Self> {
        let target_type = f.string("target_type")?;
        check_erasure_target(SCHEMA_VERSION, &target_type)?;
        Ok(Self {
            target_type,
            target_id: f.u64("target_id")?,
            tx: f.tx("tx")?,
            reason: f.string("reason")?,
            principal: f.string("principal")?,
        })
    }
}

impl WalRecord for WithdrawalRow {
    const TYPE: WalRecordType = WalRecordType::Withdrawal;

    fn entity_id(&self) -> u64 {
        0
    }

    fn batch_id(&self) -> &str {
        &self.batch_id
    }

    fn payload(&self) -> Result<Value> {
        Ok(Obj::default()
            .put("batch_id", self.batch_id.as_str())
            .put("tx", self.tx.get())
            .put("principal", self.principal.as_str())
            .put("reason", self.reason.as_str())
            .put("purge", self.purge)
            .into_value())
    }

    fn from_payload(f: &mut Fields, _: Option<String>) -> Result<Self> {
        Ok(Self {
            batch_id: f.string("batch_id")?,
            tx: f.tx("tx")?,
            principal: f.string("principal")?,
            reason: f.string("reason")?,
            purge: f.bool("purge")?,
        })
    }
}
