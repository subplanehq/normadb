use super::*;

fn assert_send<T: Send>(_: &T) {}

/// The futures of the async API are `Send`. They are built and dropped
/// without being polled, so nothing is sent.
#[test]
fn futures_are_send() -> Result<()> {
    let client = NormaClient::builder("http://127.0.0.1:9").build()?;
    assert_send(&client.health());
    assert_send(&client.ready());
    assert_send(&client.metrics());
    let create = CreateDatabaseRequest::new("db", "pack");
    assert_send(&client.create_database(&create));
    assert_send(&client.list_databases(&ListDatabasesOptions::default()));
    assert_send(&client.get_database("db"));
    assert_send(&client.delete_database("db", false));
    let mount = MountDatabaseRequest::new("memory:///db");
    assert_send(&client.mount_database("db", &mount));
    assert_send(&client.unmount_database("db"));
    let db = client.database("db");
    let raw = db.with_raw_response();
    let view = db.at().as_of("2024-01-01");
    assert_send(&db.snapshot());
    assert_send(&view.query("x").send());
    assert_send(&std::future::IntoFuture::into_future(view.query("x")));
    assert_send(&raw.query("x").send());
    assert_send(&view.get("/a").send());
    assert_send(&view.lookup(["/a"]).send());
    assert_send(&view.text([Span::new(1, 0, 1)]));
    assert_send(&view.traverse("/a", Direction::In).send());
    let record = AuditRecord {
        request: QueryRequest::text("x"),
        token: "t".into(),
        expect_result_sha256: "r".into(),
        labels: None,
    };
    assert_send(&view.replay(&record));
    let mut pager = view.scan(ScanRequest::default());
    assert_send(&pager.next());
    assert_send(&view.changes(0, None).collect_all());
    let cs = ChangeSet::new("p");
    assert_send(&db.mutate(&cs).send());
    assert_send(&db.sync(SyncRequest::upsert(Vec::new())).send());
    assert_send(&db.update_version_state(1).valid_to("2030-01-01").send());
    assert_send(&db.retract_edge(1).send());
    assert_send(&db.review(ReviewItem::approve(TargetId::version(1))).send());
    assert_send(&db.erase([ErasureTarget::node(1)], "r").send());
    assert_send(&db.resolve_mention(1, "/a"));
    assert_send(&db.redirect_node("/a", "/b"));
    assert_send(&db.pin().send());
    assert_send(&db.drafts().create(&cs));
    assert_send(&db.drafts().submit("d").send());
    assert_send(&db.drafts().list());
    assert_send(&db.admin().info());
    assert_send(&db.admin().verify(&[]));
    assert_send(&db.batch("p").send());
    let mut batch = db.attach_batch("b1");
    assert_send(&batch.flush());
    assert_send(&batch.commit());
    Ok(())
}

/// `Debug` never prints the bearer token, header values or a URL password.
#[test]
fn debug_redacts_secrets() -> Result<()> {
    let builder = NormaClient::builder("http://user:hunter2@127.0.0.1:9")
        .token("s3cr3t-token")
        .header("x-api-key", "k3y-value");
    let shown = format!("{builder:?}");
    for secret in ["s3cr3t-token", "k3y-value", "hunter2"] {
        assert!(!shown.contains(secret), "{shown}");
    }
    assert!(shown.contains("x-api-key"), "{shown}");
    let client = builder.build()?;
    let db = client.database("db");
    let shown = format!("{client:?} {db:?} {:?}", db.at());
    for secret in ["s3cr3t-token", "k3y-value", "hunter2"] {
        assert!(!shown.contains(secret), "{shown}");
    }
    Ok(())
}

#[test]
fn invalid_token_is_rejected_without_echo() {
    let err = NormaClient::new("http://127.0.0.1:9", "bad\ntoken").err();
    let msg = err.map(|e| e.to_string()).unwrap_or_default();
    assert!(msg.starts_with("invalid_config: token"), "{msg}");
    assert!(!msg.contains("bad"), "{msg}");
}

#[test]
fn storage_urls_are_redacted_in_debug() {
    let create = CreateDatabaseRequest::new("db", "pack")
        .storage_url("http://user:hunter2@127.0.0.1:9/bucket");
    let mount = MountDatabaseRequest::new("http://user:hunter2@127.0.0.1:9/bucket");
    let shown = format!("{create:?} {mount:?}");
    assert!(!shown.contains("hunter2"), "{shown}");
}
