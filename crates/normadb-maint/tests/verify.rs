//! `verify` on a clean database and its detection of tampering
//! (spec 07 §6).
#![expect(
    clippy::unwrap_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use std::sync::Arc;

use bytes::Bytes;
use common::*;
use futures::stream::BoxStream;
use normadb_maint::{
    apply_pack_change, compact_all, execute_compaction, execute_wal_flush, select_wal_flush_plan,
    verify, VerifyCheck, VerifyReport, WalFlushTrigger,
};
use normadb_pack::DomainPack;
use normadb_store::{layout, DatabaseStore, ObjectStoreClient};
use normadb_types::{DbSettings, TimestampUs, Tx};
use normadb_write::commit::{create_database, Committer, GroupOp};
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult,
};

fn rules(r: &VerifyReport, check: VerifyCheck) -> Vec<String> {
    r.check(check)
        .unwrap()
        .issues
        .iter()
        .map(|i| i.rule.clone())
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_clean_database_passes_every_check() {
    let db = db(LEGAL).await;
    rich_dataset(&db).await;
    let r = verify(&db.store, &VerifyCheck::ALL).await.unwrap();
    assert!(r.passed, "{r:#?}");
    assert_eq!(r.tx, db.head().await.tx);
    assert_eq!(r.checks.len(), VerifyCheck::ALL.len());
    for c in &r.checks {
        assert!(c.passed && c.issues.is_empty(), "{c:#?}");
        assert!(c.checked > 0, "{:?} checked nothing", c.check);
    }
    let r = verify(&db.store, &[VerifyCheck::Chain]).await.unwrap();
    assert_eq!(r.checks.len(), 1);
    assert!(r.check(VerifyCheck::Files).is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_tampered_sidecar_fails_files_and_rebuild() {
    let db = db(LEGAL).await;
    rich_dataset(&db).await;
    let head = db.head().await;
    let target = head
        .segments
        .iter()
        .flat_map(|s| s.index.iter())
        .max_by_key(|f| f.size)
        .unwrap()
        .clone();
    let mut bytes = db.store.client().get(&target.path).await.unwrap().to_vec();
    let mid = bytes.len() / 2;
    bytes[mid] ^= 0xFF;
    db.store
        .client()
        .put_overwrite(&target.path, Bytes::from(bytes))
        .await
        .unwrap();

    let r = verify(&db.store, &VerifyCheck::ALL).await.unwrap();
    assert!(!r.passed);
    assert!(r.check(VerifyCheck::Chain).unwrap().passed);
    let files = r.check(VerifyCheck::Files).unwrap();
    assert!(!files.passed);
    assert!(rules(&r, VerifyCheck::Files).contains(&"sha256".to_owned()));
    assert!(files
        .issues
        .iter()
        .any(|i| i.target.as_deref() == Some(target.path.as_str())));
    let rebuild = r.check(VerifyCheck::Rebuild).unwrap();
    assert!(!rebuild.passed, "{rebuild:#?}");
    assert!(rebuild
        .issues
        .iter()
        .any(|i| i.message.contains("stored sidecar")));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_rewritten_manifest_breaks_the_hash_chain() {
    let db = db(LEGAL).await;
    rich_dataset(&db).await;
    assert!(db.head().await.tx.get() >= 4);
    let path = layout::manifest_path(Tx::new(3).unwrap());
    let raw = db.store.client().get(&path).await.unwrap();
    let mut doc: serde_json::Value = serde_json::from_slice(&raw).unwrap();
    let at = doc["committed_at"].as_i64().expect("committed_at in µs");
    doc["committed_at"] = serde_json::json!(at + 1);
    let edited = serde_json::to_vec(&doc).unwrap();
    assert_ne!(edited, raw.to_vec());
    db.store
        .client()
        .put_overwrite(&path, Bytes::from(edited))
        .await
        .unwrap();

    let r = verify(&db.store, &[VerifyCheck::Chain]).await.unwrap();
    assert!(!r.passed);
    let chain = r.check(VerifyCheck::Chain).unwrap();
    let broken = chain
        .issues
        .iter()
        .find(|i| i.rule == "prev_sha256")
        .unwrap_or_else(|| panic!("{chain:#?}"));
    assert_eq!(broken.target.as_deref(), Some("manifest 4"), "{broken:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn lexical_totals_that_differ_from_the_rows_are_reported() {
    let db = db(LEGAL).await;
    rich_dataset(&db).await;
    db.c.commit_wal_batch(GroupOp::new(
        B::new()
            .node("/s/logged", "statute_section", serde_json::json!({}))
            .vp("v", "/s/logged", "A logged rule.", serde_json::json!({}))
            .0,
        alice(),
    ))
    .await
    .unwrap();
    let mut head = db.head().await;
    assert_eq!(head.wal.len(), 1);
    let r = verify(&db.store, &[VerifyCheck::Rebuild]).await.unwrap();
    assert!(r.passed, "{r:#?}");

    head.lexical_stats.get_mut("body").unwrap().docs -= 1;
    db.store
        .client()
        .put_overwrite(
            &layout::manifest_path(head.tx),
            Bytes::from(head.to_canonical_bytes().unwrap()),
        )
        .await
        .unwrap();
    let store = Arc::new(DatabaseStore::new(db.store.client().clone()));
    let r = verify(&store, &[VerifyCheck::Rebuild]).await.unwrap();
    let issues = &r.check(VerifyCheck::Rebuild).unwrap().issues;
    assert_eq!(rules(&r, VerifyCheck::Rebuild), ["lexical_stats"]);
    assert_eq!(issues[0].target.as_deref(), Some("body"), "{issues:#?}");

    let c = Committer::start(Arc::clone(&store), "writer-2")
        .await
        .unwrap();
    let flush = select_wal_flush_plan(&head, WalFlushTrigger::Force, TimestampUs::now()).unwrap();
    execute_wal_flush(&c, &flush).await.unwrap();
    let all = compact_all(&store.read_head(None).await.unwrap().0).unwrap();
    execute_compaction(&c, &all).await.unwrap();
    let r = verify(&store, &VerifyCheck::ALL).await.unwrap();
    assert!(r.passed, "compacting every segment recounts them: {r:#?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_missing_manifest_is_a_gap() {
    let db = db(LEGAL).await;
    rich_dataset(&db).await;
    let path = layout::manifest_path(Tx::new(2).unwrap());
    db.store.client().delete(&path).await.unwrap();
    let r = verify(&db.store, &[VerifyCheck::Chain]).await.unwrap();
    assert!(!r.passed);
    assert!(
        rules(&r, VerifyCheck::Chain).contains(&"gap".to_owned()),
        "{r:#?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stricter_pack_exposes_invariant_violations() {
    let db = db(LEGAL).await;
    rich_dataset(&db).await;
    let text = LEGAL.replace(r#"version = "1.0.0""#, r#"version = "1.0.1""#)
        + "\n[[invariant]]\ntype = \"required_attr\"\nnode_kind = \"statute_section\"\nkeys = [\"enacted_by\"]\n";
    let strict = DomainPack::parse(&text).unwrap();
    apply_pack_change(&db.c, &strict).await.unwrap();
    let r = verify(&db.store, &VerifyCheck::ALL).await.unwrap();
    assert!(!r.passed);
    let inv = r.check(VerifyCheck::Invariants).unwrap();
    assert!(!inv.passed);
    assert!(
        inv.issues.iter().all(|i| i.rule == "required_attr"),
        "{inv:#?}"
    );
    assert!(r.check(VerifyCheck::Chain).unwrap().passed);
    assert!(r.check(VerifyCheck::Files).unwrap().passed);
    let rb = r.check(VerifyCheck::Rebuild).unwrap();
    assert!(rb.passed, "{rb:#?}");
}

#[derive(Debug)]
struct Versioned {
    inner: object_store::memory::InMemory,
    version: Option<&'static str>,
    under: &'static str,
}

impl std::fmt::Display for Versioned {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Versioned({})", self.inner)
    }
}

#[async_trait::async_trait]
impl ObjectStore for Versioned {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let mut got = self.inner.get_opts(location, options).await?;
        got.meta.version = if location.as_ref().contains(self.under) {
            self.version.map(str::to_owned)
        } else {
            Some("null".to_owned())
        };
        Ok(got)
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

async fn versioned_db(version: Option<&'static str>, under: &'static str) -> Arc<DatabaseStore> {
    let backend = Arc::new(Versioned {
        inner: object_store::memory::InMemory::new(),
        version,
        under,
    });
    let client = ObjectStoreClient::new(backend as Arc<dyn ObjectStore>, Path::from("db"));
    let store = Arc::new(DatabaseStore::new(client));
    let pack = DomainPack::parse(LEGAL).unwrap();
    let settings = DbSettings {
        grace_secs: 600,
        ..DbSettings::default()
    };
    create_database(&store, &pack, Some(settings), "creator")
        .await
        .unwrap();
    store
}

#[tokio::test(flavor = "multi_thread")]
async fn files_warns_when_the_store_keeps_object_versions() {
    let store = versioned_db(Some("3HL4kqtJlcpXroDTDmJ+rmSpXd3dIbrHY"), "").await;
    let r = verify(&store, &[VerifyCheck::Files]).await.unwrap();
    assert!(r.passed, "{r:#?}");
    let files = r.check(VerifyCheck::Files).unwrap();
    assert!(files.issues.is_empty(), "{files:#?}");
    let [warning] = files.warnings.as_slice() else {
        panic!("{files:#?}");
    };
    assert_eq!(warning.rule, "bucket_versioning");
    assert_eq!(warning.target, Some(layout::manifest_path(r.tx)));
    assert!(
        warning.message.contains("noncurrent")
            && warning.message.contains("600 s")
            && warning.message.contains("lifecycle configuration"),
        "{}",
        warning.message
    );
    let json = serde_json::to_value(&r).unwrap();
    assert_eq!(
        json["checks"][0]["warnings"][0]["rule"],
        "bucket_versioning"
    );

    let store = versioned_db(Some("3HL4kqtJlcpXroDTDmJ+rmSpXd3dIbrHY"), "packs/").await;
    let r = verify(&store, &[VerifyCheck::Files]).await.unwrap();
    let files = r.check(VerifyCheck::Files).unwrap();
    let head = store.read_head(None).await.unwrap().0;
    let [warning] = files.warnings.as_slice() else {
        panic!("a suspended bucket keeps the pack's version: {files:#?}");
    };
    assert_eq!(warning.target.as_deref(), Some(head.pack.path.as_str()));

    for version in [None, Some("null")] {
        let store = versioned_db(version, "").await;
        let r = verify(&store, &[VerifyCheck::Files]).await.unwrap();
        let files = r.check(VerifyCheck::Files).unwrap();
        assert!(r.passed && files.warnings.is_empty(), "{files:#?}");
        let json = serde_json::to_value(&r).unwrap();
        assert!(json["checks"][0].get("warnings").is_none(), "{json}");
    }
}
