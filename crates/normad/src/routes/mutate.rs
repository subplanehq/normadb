//! Synchronous interactive mutations (spec 08 §6.5): `mutate`, `versions`,
//! state patches and retractions of versions and edges. Every request
//! becomes one staged batch committed through the database's group
//! committer and answers once its commit is durable.

use std::collections::BTreeMap;
use std::time::Instant;

use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use normadb_types::{BatchId, Identity, Lifecycle, Permission, Sha256, Source, TargetType, Tx};
use normadb_write::build::{
    BatchMetadata, InputEdge, InputErasure, InputMention, InputNode, InputPassage, InputRedirect,
    InputResolution, InputReview, InputSpan, InputState, InputStateChange, InputStatePatchSet,
    InputVector, InputVersion, ItemRef, StagedBatch, TargetId,
};
use normadb_write::commit::{request_digest, GroupCommitOutcome, GroupOp};
use serde::Deserialize;
use serde_json::{json, Value};

use super::writes::write_ctx;
use super::{sha_hex, Reply, St, StrictJson};
use crate::error::{ApiError, ApiResult};
use crate::extract::{lacks_permission, DbCtx};
use crate::state::AppState;

/// Largest interactive request body, in bytes; larger writes go through
/// `/batches`.
pub const MAX_INTERACTIVE_BYTES: usize = 4 * 1024 * 1024;
/// Most rows of an interactive request; larger writes go through
/// `/batches`.
pub const MAX_INTERACTIVE_ROWS: usize = 1_000;
/// The idempotency header.
pub const IDEMPOTENCY_HEADER: &str = "idempotency-key";
/// Longest idempotency key, in bytes.
pub const MAX_IDEMPOTENCY_KEY: usize = 128;

/// A passage given inline on a version: the whole text unless
/// `byte_start`/`byte_len` say otherwise.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct InlinePassage {
    #[serde(default)]
    seq: Option<u32>,
    #[serde(default)]
    byte_start: Option<u32>,
    #[serde(default)]
    byte_len: Option<u32>,
    #[serde(
        default,
        deserialize_with = "normadb_write::build::deserialize_vectors"
    )]
    vectors: BTreeMap<String, Vec<f32>>,
}

/// A version of a mutation: the `versions` input row plus inline passages.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct MutateVersion {
    #[serde(rename = "ref", default)]
    ref_: Option<String>,
    node: String,
    #[serde(default)]
    variant: String,
    #[serde(default)]
    title: Option<String>,
    #[serde(default)]
    text: String,
    #[serde(default)]
    void: bool,
    #[serde(default)]
    attrs: BTreeMap<String, String>,
    #[serde(default)]
    evidence: Vec<InputSpan>,
    source: Source,
    state: InputState,
    #[serde(default)]
    passages: Vec<InlinePassage>,
}

/// A state change of a mutation: the `state_changes` input row plus
/// `expect_state_hash`.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct MutateStateChange {
    target: TargetId,
    set: InputStatePatchSet,
    #[serde(default)]
    correction: Option<String>,
    #[serde(default)]
    state_note: Option<String>,
    #[serde(default)]
    expect_tx: Option<u64>,
    #[serde(default)]
    expect_state_hash: Option<Sha256>,
}

/// `POST /v1/db/{db}/mutate` (and the payload of a draft).
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct MutateRequest {
    #[serde(default)]
    pub(super) idempotency_key: Option<String>,
    #[serde(default)]
    expected_head_tx: Option<u64>,
    #[serde(default)]
    producer: Option<String>,
    #[serde(default)]
    producer_version: Option<String>,
    #[serde(default)]
    nodes: Vec<InputNode>,
    #[serde(default)]
    versions: Vec<MutateVersion>,
    #[serde(default)]
    passages: Vec<InputPassage>,
    #[serde(default)]
    vectors: Vec<InputVector>,
    #[serde(default)]
    edges: Vec<InputEdge>,
    #[serde(default)]
    mentions: Vec<InputMention>,
    #[serde(default)]
    state_changes: Vec<MutateStateChange>,
    #[serde(default)]
    reviews: Vec<InputReview>,
    #[serde(default)]
    resolutions: Vec<InputResolution>,
    #[serde(default)]
    redirects: Vec<InputRedirect>,
    #[serde(default)]
    erasures: Vec<InputErasure>,
}

#[cold]
#[inline(never)]
fn too_large(what: &str, limit: usize) -> ApiError {
    ApiError::invalid(format!(
        "the request exceeds the interactive limit of {limit} {what}; \
         submit it as a bulk batch through /batches"
    ))
}

/// Rejects a body over [`MAX_INTERACTIVE_BYTES`].
///
/// # Errors
///
/// `invalid_request` for a larger body.
pub(super) fn check_interactive_bytes(len: usize) -> ApiResult<()> {
    if len > MAX_INTERACTIVE_BYTES {
        return Err(too_large("bytes", MAX_INTERACTIVE_BYTES));
    }
    Ok(())
}

/// Checks an idempotency key: 1 to [`MAX_IDEMPOTENCY_KEY`] printable
/// ASCII characters.
///
/// # Errors
///
/// `invalid_request` for any other key.
pub(super) fn check_idempotency_key(key: &str) -> ApiResult<()> {
    let ok = !key.is_empty()
        && key.len() <= MAX_IDEMPOTENCY_KEY
        && key.bytes().all(|b| b == b' ' || b.is_ascii_graphic());
    if ok {
        Ok(())
    } else {
        Err(ApiError::invalid(format!(
            "an idempotency key is 1 to {MAX_IDEMPOTENCY_KEY} printable ASCII characters"
        )))
    }
}

/// The `Idempotency-Key` header, checked.
///
/// # Errors
///
/// `invalid_request` for a header that is not a valid key.
pub(super) fn header_key(headers: &HeaderMap) -> ApiResult<Option<String>> {
    let Some(v) = headers.get(IDEMPOTENCY_HEADER) else {
        return Ok(None);
    };
    let key = v
        .to_str()
        .map_err(|_| ApiError::invalid("the Idempotency-Key header is not ASCII"))?;
    check_idempotency_key(key)?;
    Ok(Some(key.to_owned()))
}

/// The idempotency key of a request: the header or the body field (both
/// only when equal), else `fallback`.
///
/// # Errors
///
/// `invalid_request` for an invalid key or a header and body field that
/// differ.
pub(super) fn resolve_key(
    header: Option<String>,
    body: Option<String>,
    fallback: Option<String>,
) -> ApiResult<Option<String>> {
    if let Some(b) = &body {
        check_idempotency_key(b)?;
    }
    match (header, body) {
        (Some(h), Some(b)) if h != b => Err(ApiError::invalid(
            "the Idempotency-Key header and the idempotency_key field differ",
        )),
        (Some(k), _) | (None, Some(k)) => Ok(Some(k)),
        (None, None) => Ok(fallback),
    }
}

/// The batch ID an idempotency key maps to: the key itself when it is a
/// canonical ULID, else a ULID derived from the SHA-256 of the principal
/// and the key, so retries of one caller replay and keys of different
/// callers never collide.
///
/// # Errors
///
/// `invalid_request` when the derived ID does not parse (never for a valid
/// key).
pub(super) fn batch_id_for(principal: &str, key: Option<&str>) -> ApiResult<BatchId> {
    let Some(key) = key else {
        return Ok(BatchId::generate());
    };
    if let Ok(id) = BatchId::parse(key) {
        return Ok(id);
    }
    let mut material = Vec::with_capacity(32 + principal.len() + key.len());
    material.extend_from_slice(b"normadb:idempotency:v1\n");
    material.extend_from_slice(principal.as_bytes());
    material.push(b'\n');
    material.extend_from_slice(key.as_bytes());
    let digest = Sha256::digest(&material);
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest.as_bytes()[..16]);
    let ulid = ulid::Ulid(u128::from_be_bytes(bytes));
    Ok(BatchId::parse(&ulid.to_string())?)
}

fn tx_of(t: u64) -> ApiResult<Tx> {
    Tx::new(t).ok_or_else(|| ApiError::invalid("expected_head_tx must be at least 1"))
}

fn sets_review_state(set: &InputStatePatchSet) -> bool {
    set.lifecycle == Some(Lifecycle::Verified) || set.tier.is_some()
}

impl MutateRequest {
    /// Every row the request adds, inline passages included.
    pub(super) fn row_count(&self) -> usize {
        let inline: usize = self.versions.iter().map(|v| v.passages.len()).sum();
        self.nodes.len()
            + self.versions.len()
            + inline
            + self.passages.len()
            + self.vectors.len()
            + self.edges.len()
            + self.mentions.len()
            + self.state_changes.len()
            + self.reviews.len()
            + self.resolutions.len()
            + self.redirects.len()
            + self.erasures.len()
    }

    /// The permissions the request needs beyond `write`.
    fn extra_permissions(&self) -> Vec<Permission> {
        let mut perms = Vec::new();
        let non_proposed = self
            .versions
            .iter()
            .map(|v| v.state.lifecycle)
            .chain(self.edges.iter().map(|e| e.state.lifecycle))
            .any(|l| l != Lifecycle::Proposed);
        if non_proposed
            || !self.reviews.is_empty()
            || self.state_changes.iter().any(|c| sets_review_state(&c.set))
        {
            perms.push(Permission::Review);
        }
        if !self.erasures.is_empty() {
            perms.push(Permission::Erase);
        }
        perms
    }

    /// The group commit operation of the request for `identity`, with
    /// idempotency key `key`.
    ///
    /// # Errors
    ///
    /// `invalid_request` for an empty or oversized request or an invalid
    /// field, `forbidden` when a needed permission is missing.
    pub(super) fn into_op(self, identity: &Identity, key: Option<&str>) -> ApiResult<GroupOp> {
        let rows = self.row_count();
        if rows == 0 {
            return Err(ApiError::invalid("the mutation adds no row"));
        }
        if rows > MAX_INTERACTIVE_ROWS {
            return Err(too_large("rows", MAX_INTERACTIVE_ROWS));
        }
        let extra = self.extra_permissions();
        if let Some(p) = extra.iter().find(|p| !identity.has_permission(**p)) {
            return Err(lacks_permission(identity, std::slice::from_ref(p)));
        }
        let producer = match self.producer {
            Some(p) if p.trim().is_empty() => {
                return Err(ApiError::invalid("producer must not be empty"))
            }
            Some(p) => p,
            None => identity.principal.clone(),
        };
        let meta = BatchMetadata {
            batch_id: batch_id_for(&identity.principal, key)?,
            producer,
            producer_version: self.producer_version,
            note: None,
            created_by_principal: Some(identity.principal.clone()),
            created_by_class: Some(identity.principal_class.clone()),
            import: false,
        };
        let mut batch = StagedBatch::new(meta);
        batch.nodes = self.nodes;
        batch.versions.reserve(self.versions.len());
        batch.passages = self.passages;
        batch.vectors = self.vectors;
        for (i, v) in self.versions.into_iter().enumerate() {
            let ref_ = match v.ref_ {
                Some(r) => Some(r),
                None if !v.passages.is_empty() => Some(format!("$versions[{i}]")),
                None => None,
            };
            let text_len = u32::try_from(v.text.len())
                .map_err(|_| ApiError::invalid("a version text exceeds 4 GiB"))?;
            for (j, p) in v.passages.into_iter().enumerate() {
                let r = ref_.clone().unwrap_or_default();
                let start = p.byte_start.unwrap_or(0);
                let len = p.byte_len.unwrap_or_else(|| text_len.saturating_sub(start));
                let seq = match p.seq {
                    Some(s) => s,
                    None => u32::try_from(j)
                        .map_err(|_| ApiError::invalid("too many inline passages"))?,
                };
                batch.passages.push(InputPassage {
                    version: ItemRef::Ref(r),
                    seq,
                    byte_start: start,
                    byte_len: len,
                    vectors: p.vectors,
                });
            }
            batch.versions.push(InputVersion {
                ref_,
                node: v.node,
                variant: v.variant,
                title: v.title,
                text: v.text,
                void: v.void,
                attrs: v.attrs,
                evidence: v.evidence,
                source: v.source,
                state: v.state,
            });
        }
        batch.edges = self.edges;
        batch.mentions = self.mentions;
        let mut hashes = Vec::new();
        batch.state_changes.reserve(self.state_changes.len());
        for c in self.state_changes {
            if let Some(h) = c.expect_state_hash {
                hashes.push((c.target.target_type, c.target.id, h));
            }
            batch.state_changes.push(InputStateChange {
                target: c.target,
                set: c.set,
                correction: c.correction,
                state_note: c.state_note,
                expect_tx: c.expect_tx,
            });
        }
        batch.reviews = self.reviews;
        batch.resolutions = self.resolutions;
        batch.redirects = self.redirects;
        batch.erasures = self.erasures;
        let digest = key.map(|_| request_digest("mutate", &batch)).transpose()?;
        let mut op = GroupOp::new(batch, identity.clone());
        op.request_digest = digest;
        if let Some(t) = self.expected_head_tx {
            op = op.with_expected_head_tx(tx_of(t)?);
        }
        for (t, id, h) in hashes {
            op = op.with_expect_state_hash(t, id, h);
        }
        Ok(op)
    }
}

/// The synchronous response of an interactive mutation (spec 08 §6.5).
pub(super) fn outcome_json(o: &GroupCommitOutcome) -> Value {
    let mut versions = BTreeMap::new();
    let mut edges = BTreeMap::new();
    for h in &o.state_hashes {
        let hex = Value::String(h.state_hash.to_hex());
        match h.target_type {
            TargetType::Version => {
                versions.insert(h.target_id.to_string(), hex);
            }
            TargetType::Edge => {
                edges.insert(h.target_id.to_string(), hex);
            }
            TargetType::Mention | TargetType::Node | TargetType::NodeAttrs => {}
        }
    }
    json!({
        "tx": o.tx,
        "manifest_sha256": sha_hex(&o.manifest_sha256),
        "batch_id": o.batch_id,
        "kind": o.kind,
        "idempotent_replay": o.idempotent_replay,
        "assigned": o.assigned,
        "state_hashes": {"versions": versions, "edges": edges},
        "triggered": o.triggered,
    })
}

/// Commits `op` through the group committer of `ctx`'s database and
/// records it (`kind` names the commit in the metrics).
///
/// # Errors
///
/// The operation's own commit error.
pub(super) async fn commit_op(
    st: &AppState,
    ctx: &DbCtx,
    op: GroupOp,
    kind: &'static str,
) -> ApiResult<GroupCommitOutcome> {
    let started = Instant::now();
    let group = ctx.db.group_committer().await?;
    let out = group.submit(op).await;
    drop(group);
    let out = out?;
    ctx.db.record_wal_commit(&out, started);
    if !out.idempotent_replay {
        ctx.db.record_commit(kind, started);
    }
    st.mark_dirty(&ctx.db.name);
    ctx.db.observe_tx(out.tx);
    Ok(out)
}

async fn respond(st: &AppState, ctx: &DbCtx, op: GroupOp, kind: &'static str) -> ApiResult<Reply> {
    let out = commit_op(st, ctx, op, kind).await.map_err(|e| ctx.err(e))?;
    Reply::json(StatusCode::OK, &outcome_json(&out), Some(out.tx.get()))
}

/// Authorizes a write and checks the body size and idempotency header.
async fn interactive_ctx(
    st: &AppState,
    body: &StrictJson,
    db: &str,
) -> ApiResult<(DbCtx, Option<String>)> {
    let ctx = write_ctx(st, body.headers(), db).await?;
    check_interactive_bytes(body.bytes().len()).map_err(|e| ctx.err(e))?;
    let key = header_key(body.headers()).map_err(|e| ctx.err(e))?;
    Ok((ctx, key))
}

pub(super) async fn mutate(
    State(st): St,
    Path(db): Path<String>,
    body: StrictJson,
) -> ApiResult<Reply> {
    let (ctx, header) = interactive_ctx(&st, &body, &db).await?;
    let req: MutateRequest = body.parse().map_err(|e| ctx.err(e))?;
    let key = resolve_key(header, req.idempotency_key.clone(), None).map_err(|e| ctx.err(e))?;
    let op = req
        .into_op(&ctx.identity, key.as_deref())
        .map_err(|e| ctx.err(e))?;
    respond(&st, &ctx, op, "mutate").await
}

/// `POST /v1/db/{db}/versions`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct CreateVersionBody {
    #[serde(default)]
    idempotency_key: Option<String>,
    #[serde(default)]
    expected_head_tx: Option<u64>,
    #[serde(default)]
    producer: Option<String>,
    #[serde(default)]
    producer_version: Option<String>,
    #[serde(default)]
    node: Option<InputNode>,
    #[serde(default)]
    node_uri: Option<String>,
    #[serde(default)]
    variant: String,
    #[serde(default)]
    title: Option<String>,
    #[serde(default)]
    text: String,
    #[serde(default)]
    void: bool,
    #[serde(default)]
    attrs: BTreeMap<String, String>,
    #[serde(default)]
    evidence: Vec<InputSpan>,
    source: Source,
    state: InputState,
    #[serde(default)]
    passages: Vec<InlinePassage>,
}

/// The `ref` of the version `POST /versions` creates.
const VERSION_REF: &str = "version";

pub(super) async fn create_version(
    State(st): St,
    Path(db): Path<String>,
    body: StrictJson,
) -> ApiResult<Reply> {
    let (ctx, header) = interactive_ctx(&st, &body, &db).await?;
    let b: CreateVersionBody = body.parse().map_err(|e| ctx.err(e))?;
    let (nodes, uri) = match (b.node, b.node_uri) {
        (Some(n), None) => {
            let uri = n.uri.clone();
            (vec![n], uri)
        }
        (None, Some(u)) => (Vec::new(), u),
        _ => return Err(ctx.err(ApiError::invalid("give exactly one of node and node_uri"))),
    };
    let key = resolve_key(header, b.idempotency_key, None).map_err(|e| ctx.err(e))?;
    let req = MutateRequest {
        idempotency_key: None,
        expected_head_tx: b.expected_head_tx,
        producer: b.producer,
        producer_version: b.producer_version,
        nodes,
        versions: vec![MutateVersion {
            ref_: Some(VERSION_REF.to_owned()),
            node: uri,
            variant: b.variant,
            title: b.title,
            text: b.text,
            void: b.void,
            attrs: b.attrs,
            evidence: b.evidence,
            source: b.source,
            state: b.state,
            passages: b.passages,
        }],
        ..MutateRequest::default()
    };
    let op = req
        .into_op(&ctx.identity, key.as_deref())
        .map_err(|e| ctx.err(e))?;
    let out = commit_op(&st, &ctx, op, "mutate")
        .await
        .map_err(|e| ctx.err(e))?;
    let mut v = outcome_json(&out);
    if let (Some(id), Value::Object(o)) = (out.assigned.versions.get(VERSION_REF), &mut v) {
        o.insert("version_id".to_owned(), json!(id));
    }
    Reply::json(StatusCode::OK, &v, Some(out.tx.get()))
}

/// `PATCH /v1/db/{db}/versions/{id}/state` and `…/edges/{id}/state`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct StatePatchBody {
    set: InputStatePatchSet,
    #[serde(default)]
    correction: Option<String>,
    #[serde(default)]
    state_note: Option<String>,
    #[serde(default)]
    expect_tx: Option<u64>,
    #[serde(default)]
    expect_state_hash: Option<Sha256>,
    #[serde(default)]
    expected_head_tx: Option<u64>,
    #[serde(default)]
    idempotency_key: Option<String>,
}

/// `POST /v1/db/{db}/versions/{id}/retract` and `…/edges/{id}/retract`.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RetractBody {
    #[serde(default)]
    note: Option<String>,
    #[serde(default)]
    expect_tx: Option<u64>,
    #[serde(default)]
    expect_state_hash: Option<Sha256>,
    #[serde(default)]
    expected_head_tx: Option<u64>,
    #[serde(default)]
    idempotency_key: Option<String>,
}

fn item_id(t: TargetType, raw: &str) -> ApiResult<u64> {
    raw.parse::<u64>()
        .ok()
        .filter(|id| *id > 0)
        .ok_or_else(|| ApiError::not_found(format!("unknown {t} {raw:?}")))
}

fn single_change(change: MutateStateChange, expected_head_tx: Option<u64>) -> MutateRequest {
    MutateRequest {
        expected_head_tx,
        state_changes: vec![change],
        ..MutateRequest::default()
    }
}

async fn patch_state(
    st: &AppState,
    db: &str,
    raw_id: &str,
    target_type: TargetType,
    body: StrictJson,
) -> ApiResult<Reply> {
    let (ctx, header) = interactive_ctx(st, &body, db).await?;
    let id = item_id(target_type, raw_id).map_err(|e| ctx.err(e))?;
    let b: StatePatchBody = body.parse().map_err(|e| ctx.err(e))?;
    let key = resolve_key(header, b.idempotency_key, None).map_err(|e| ctx.err(e))?;
    let req = single_change(
        MutateStateChange {
            target: TargetId { target_type, id },
            set: b.set,
            correction: b.correction,
            state_note: b.state_note,
            expect_tx: b.expect_tx,
            expect_state_hash: b.expect_state_hash,
        },
        b.expected_head_tx,
    );
    let op = req
        .into_op(&ctx.identity, key.as_deref())
        .map_err(|e| ctx.err(e))?;
    respond(st, &ctx, op, "state").await
}

async fn retract(
    st: &AppState,
    db: &str,
    raw_id: &str,
    target_type: TargetType,
    body: StrictJson,
) -> ApiResult<Reply> {
    let (ctx, header) = interactive_ctx(st, &body, db).await?;
    let id = item_id(target_type, raw_id).map_err(|e| ctx.err(e))?;
    let b: RetractBody = body.parse_opt().map_err(|e| ctx.err(e))?;
    let key = resolve_key(header, b.idempotency_key, None).map_err(|e| ctx.err(e))?;
    let req = single_change(
        MutateStateChange {
            target: TargetId { target_type, id },
            set: InputStatePatchSet {
                lifecycle: Some(Lifecycle::Retracted),
                ..InputStatePatchSet::default()
            },
            correction: None,
            state_note: b.note,
            expect_tx: b.expect_tx,
            expect_state_hash: b.expect_state_hash,
        },
        b.expected_head_tx,
    );
    let op = req
        .into_op(&ctx.identity, key.as_deref())
        .map_err(|e| ctx.err(e))?;
    respond(st, &ctx, op, "retract").await
}

pub(super) async fn patch_version_state(
    State(st): St,
    Path((db, id)): Path<(String, String)>,
    body: StrictJson,
) -> ApiResult<Reply> {
    patch_state(&st, &db, &id, TargetType::Version, body).await
}

pub(super) async fn patch_edge_state(
    State(st): St,
    Path((db, id)): Path<(String, String)>,
    body: StrictJson,
) -> ApiResult<Reply> {
    patch_state(&st, &db, &id, TargetType::Edge, body).await
}

pub(super) async fn retract_version(
    State(st): St,
    Path((db, id)): Path<(String, String)>,
    body: StrictJson,
) -> ApiResult<Reply> {
    retract(&st, &db, &id, TargetType::Version, body).await
}

pub(super) async fn retract_edge(
    State(st): St,
    Path((db, id)): Path<(String, String)>,
    body: StrictJson,
) -> ApiResult<Reply> {
    retract(&st, &db, &id, TargetType::Edge, body).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn idempotency_keys_are_checked_and_map_deterministically() {
        assert!(check_idempotency_key("").is_err());
        assert!(check_idempotency_key(&"k".repeat(129)).is_err());
        assert!(check_idempotency_key("tab\there").is_err());
        assert!(check_idempotency_key("é").is_err());
        assert!(check_idempotency_key("order 42/retry-1").is_ok());
        let a = batch_id_for("alice", Some("k1")).unwrap();
        assert_eq!(a, batch_id_for("alice", Some("k1")).unwrap());
        assert_ne!(a, batch_id_for("bob", Some("k1")).unwrap());
        assert_ne!(a, batch_id_for("alice", Some("k2")).unwrap());
        let ulid = BatchId::generate();
        assert_eq!(batch_id_for("x", Some(ulid.as_str())).unwrap(), ulid);
        assert!(resolve_key(Some("a".into()), Some("b".into()), None).is_err());
        assert_eq!(
            resolve_key(None, None, Some("f".into()))
                .unwrap()
                .as_deref(),
            Some("f")
        );
        assert_eq!(
            resolve_key(Some("a".into()), Some("a".into()), None)
                .unwrap()
                .as_deref(),
            Some("a")
        );
    }
}
