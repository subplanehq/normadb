//! Reader leases over HTTP (spec 07 §3.1): a served read publishes
//! `leases/<reader_id>.json` with the commit it read, a background task
//! renews it, and a clean shutdown stops the task and releases the lease.
#![expect(
    clippy::expect_used,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

mod common;

use std::path::Path;
use std::time::Duration;

use common::*;
use serde_json::{json, Value};

fn read_lease(root: &Path, reader_id: &str) -> Option<Value> {
    let p = root.join("leases").join(format!("{reader_id}.json"));
    let bytes = std::fs::read(p).ok()?;
    Some(serde_json::from_slice(&bytes).expect("lease JSON"))
}

#[tokio::test(flavor = "multi_thread")]
async fn reads_publish_and_renew_the_reader_lease() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("law");
    let mut config = static_config(standard_tokens());
    config.reader_id = Some("node-a".to_owned());
    config.lease_renew_secs = 1;
    let server = start(config).await;
    assert!(server.lease_renewal_running());
    let c = Client::new(server.addr(), Some("alice-token"));
    let url = format!("file://{}", root.display());
    let created = create_legal(&c, "law", Some(&url)).await;
    let head_tx = created["tx"].as_u64().unwrap();
    assert!(read_lease(&root, "node-a-law").is_none());

    c.post(
        "/v1/db/law/lookup",
        &json!({"as_of": "2024-03-01", "uris": ["/us/ny/lab/none"]}),
    )
    .await
    .ok(200);
    c.post(
        "/v1/db/law/lookup",
        &json!({"tx": head_tx, "as_of": "2024-03-01", "uris": ["/us/ny/lab/none"]}),
    )
    .await
    .ok(200);

    let lease = read_lease(&root, "node-a-law").expect("the read wrote the lease");
    assert_eq!(lease["reader_id"], "node-a-law", "{lease}");
    assert_eq!(lease["tx_min"].as_u64(), Some(head_tx), "{lease}");
    let first_written = lease["written_at"].clone();

    let mut renewed = false;
    for _ in 0..100 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        if read_lease(&root, "node-a-law").is_some_and(|l| l["written_at"] != first_written) {
            renewed = true;
            break;
        }
    }
    assert!(renewed, "the lease was not renewed");

    tokio::time::timeout(Duration::from_secs(10), server.shutdown())
        .await
        .expect("shutdown finishes");
    assert!(
        read_lease(&root, "node-a-law").is_none(),
        "a clean shutdown releases the lease"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn no_lease_without_the_query_role() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = static_config(standard_tokens());
    config.roles = vec![normad::Role::Committer];
    config.reader_id = Some("node-b".to_owned());
    let server = start(config).await;
    assert!(!server.lease_renewal_running());
    let c = Client::new(server.addr(), Some("alice-token"));
    let root = dir.path().join("law");
    create_legal(&c, "law", Some(&format!("file://{}", root.display()))).await;
    assert!(read_lease(&root, "node-b-law").is_none());
    server.shutdown().await;
}
