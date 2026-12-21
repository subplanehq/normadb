//! A model-based property test of the HTTP API: generated sequences of
//! keyed and unkeyed syncs, lookups, unmounts, mounts, deletions and
//! `expect_state_hash` patch races against one server. Every step checks
//! that no response is a 5xx (a 503 carrying `Retry-After` is resent, as a
//! client of the protocol does), that an unmount answers 200 while the
//! database is served and 404 once it is not, that a lookup returns the last
//! acknowledged text of each key (no lost writes), that a replayed
//! idempotency key returns the first commit's `tx` and a reused one with a
//! different body is refused (a sync that changes nothing commits no batch
//! and leaves its key unused), and that exactly one of the racing patches
//! wins.

mod common;

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};

use common::{quick_fence, resent, source, standard_tokens, start, static_config, Client, LEGAL};
use normad::{DbRootConfig, ServerConfig};
use proptest::prelude::*;
use proptest::test_runner::{Config, TestCaseError, TestRunner};
use serde_json::{json, Value};

const URIS: [&str; 3] = ["/us/ny/model/s1", "/us/ny/model/s2", "/us/ny/model/s3"];
const TEXTS: [&str; 3] = ["Alpha text.", "Beta text.", "Gamma text."];
const KEYS: u8 = 3;

#[derive(Clone, Debug)]
enum Op {
    Sync {
        uri: usize,
        text: usize,
        key: Option<u8>,
    },
    Lookup {
        uri: usize,
    },
    Unmount,
    Mount,
    Delete,
    Race {
        uri: usize,
    },
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        6 => (0..URIS.len(), 0..TEXTS.len(), prop::option::of(0..KEYS))
            .prop_map(|(uri, text, key)| Op::Sync { uri, text, key }),
        3 => (0..URIS.len()).prop_map(|uri| Op::Lookup { uri }),
        1 => Just(Op::Unmount),
        1 => Just(Op::Mount),
        1 => Just(Op::Delete),
        2 => (0..URIS.len()).prop_map(|uri| Op::Race { uri }),
    ]
}

#[derive(Default)]
struct Model {
    texts: BTreeMap<usize, usize>,
    keys: BTreeMap<u8, (Value, u64)>,
    served: bool,
}

struct Case<'a> {
    c: &'a Client,
    root: &'a Path,
    db: String,
    model: Model,
    step: usize,
}

type Step = Result<(), String>;

fn check(ok: bool, what: impl FnOnce() -> String) -> Step {
    if ok {
        Ok(())
    } else {
        Err(what())
    }
}

fn sync_body(uri: usize, text: usize) -> Value {
    let (uri, text) = (URIS[uri], TEXTS[text]);
    json!({
        "update_strategy": "retract_and_replace",
        "items": [{
            "uri": uri,
            "kind": "statute_section",
            "scope": "us/ny",
            "variant": "en",
            "text": text,
            "source": source(&format!("https://example.org{uri}")),
            "state": {"valid_from": "2020-01-01", "asserted_at": "2019-12-01", "tier": "machine"},
            "passages": [{"seq": 0, "byte_start": 0, "byte_len": text.len()}],
        }],
    })
}

impl Case<'_> {
    fn path(&self, rest: &str) -> String {
        format!("/v1/db/{}{rest}", self.db)
    }

    async fn send(
        &self,
        method: &str,
        path: &str,
        body: &Value,
        key: Option<&str>,
    ) -> common::Resp {
        let headers: Vec<(&str, &str)> = key.map(|k| ("Idempotency-Key", k)).into_iter().collect();
        resent(|| self.c.send_with(method, path, body, &headers)).await
    }

    async fn create(&mut self) -> Step {
        let r = self
            .send(
                "POST",
                "/v1/databases",
                &json!({"name": self.db, "pack_toml": LEGAL}),
                None,
            )
            .await;
        check(r.status == 201, || {
            format!("create {}: {} {}", self.db, r.status, r.json())
        })?;
        self.model = Model {
            served: true,
            ..Model::default()
        };
        Ok(())
    }

    async fn current(&self, uri: usize) -> Result<Option<Value>, String> {
        let body = json!({"as_of": "2024-03-01", "uris": [URIS[uri]],
                          "lifecycle": ["proposed", "verified"], "include_text": true});
        let r = self.send("POST", &self.path("/lookup"), &body, None).await;
        check(r.status == 200, || {
            format!("lookup: {} {}", r.status, r.json())
        })?;
        let versions = r.json()["results"][0]["versions"].clone();
        let versions = versions.as_array().cloned().unwrap_or_default();
        check(versions.len() <= 1, || {
            format!("two current versions: {versions:?}")
        })?;
        Ok(versions.into_iter().next())
    }

    async fn apply(&mut self, op: &Op) -> Step {
        self.step += 1;
        if matches!(op, Op::Sync { .. } | Op::Lookup { .. } | Op::Race { .. }) {
            self.model.served = true;
        }
        match *op {
            Op::Sync { uri, text, key } => self.sync(uri, text, key).await,
            Op::Lookup { uri } => {
                let got = self.current(uri).await?;
                let text = got.as_ref().map(|v| v["text"].clone());
                let want = self.model.texts.get(&uri).map(|&t| json!(TEXTS[t]));
                check(text == want, || {
                    format!("lookup {}: got {text:?}, acknowledged {want:?}", URIS[uri])
                })
            }
            Op::Unmount => {
                let r = self
                    .send(
                        "POST",
                        &format!("/v1/databases/{}/unmount", self.db),
                        &json!({}),
                        None,
                    )
                    .await;
                let want = if self.model.served { 200 } else { 404 };
                self.model.served = false;
                check(r.status == want, || {
                    format!("unmount: {} (expected {want}) {}", r.status, r.json())
                })
            }
            Op::Mount => {
                let storage = format!("file://{}", self.root.join(&self.db).display());
                let r = self
                    .send(
                        "POST",
                        &format!("/v1/databases/{}/mount", self.db),
                        &json!({"storage": storage}),
                        None,
                    )
                    .await;
                check(r.status == 200, || {
                    format!("mount: {} {}", r.status, r.json())
                })?;
                self.model.served = true;
                Ok(())
            }
            Op::Delete => {
                let body = json!({"confirm_database": self.db, "delete_data": true});
                let r = self
                    .send("DELETE", &format!("/v1/databases/{}", self.db), &body, None)
                    .await;
                check(r.status == 200, || {
                    format!("delete: {} {}", r.status, r.json())
                })?;
                let head = self.path("/head");
                let gone = resent(|| self.c.get(&head)).await;
                check(gone.status == 404, || {
                    format!("head after delete: {}", gone.status)
                })?;
                self.create().await
            }
            Op::Race { uri } => self.race(uri).await,
        }
    }

    async fn sync(&mut self, uri: usize, text: usize, key: Option<u8>) -> Step {
        let body = sync_body(uri, text);
        let key_name = key.map(|k| format!("model-{}-{k}", self.db));
        let r = self
            .send("POST", &self.path("/sync"), &body, key_name.as_deref())
            .await;
        let out = r.json();
        match key.and_then(|k| self.model.keys.get(&k)) {
            Some((first, tx)) if *first == body => {
                check(r.status == 200, || format!("replay: {} {out}", r.status))?;
                check(out["idempotent_replay"] == true && out["tx"] == *tx, || {
                    format!("replay of tx {tx} answered {out}")
                })
            }
            Some(_) => check(
                r.status == 409 && out["error"]["details"][0]["rule"] == "idempotency_key",
                || format!("reused key with another body: {} {out}", r.status),
            ),
            None => {
                check(r.status == 200, || format!("sync: {} {out}", r.status))?;
                check(out["idempotent_replay"] != true, || {
                    format!("first use replayed: {out}")
                })?;
                if out["batch_id"].is_null() {
                    check(self.model.texts.get(&uri) == Some(&text), || {
                        format!("a sync of new text committed no batch: {out}")
                    })?;
                } else if let Some(k) = key {
                    let tx = out["tx"].as_u64().unwrap_or_else(|| r.tx());
                    self.model.keys.insert(k, (body, tx));
                }
                self.model.texts.insert(uri, text);
                Ok(())
            }
        }
    }

    async fn race(&mut self, uri: usize) -> Step {
        let Some(version) = self.current(uri).await? else {
            return Ok(());
        };
        let id = version["version_id"].as_u64().ok_or("no version_id")?;
        let hash = version["state_hash"]
            .as_str()
            .ok_or("no state_hash")?
            .to_owned();
        let flagged = version["flags"]
            .as_array()
            .is_some_and(|f| f.contains(&json!("translation")));
        let set = if flagged {
            json!({"flags_clear": ["translation"]})
        } else {
            json!({"flags_set": ["translation"]})
        };
        let body = json!({"set": set, "expect_state_hash": hash});
        let path = self.path(&format!("/versions/{id}/state"));
        let keys = [0, 1, 2].map(|i| format!("race-{}-{}-{i}", self.db, self.step));
        let (a, b, c) = tokio::join!(
            self.send("PATCH", &path, &body, Some(&keys[0])),
            self.send("PATCH", &path, &body, Some(&keys[1])),
            self.send("PATCH", &path, &body, Some(&keys[2])),
        );
        let replies = [a, b, c];
        let statuses: Vec<u16> = replies.iter().map(|r| r.status).collect();
        let winners = statuses.iter().filter(|&&s| s == 200).count();
        check(
            winners == 1 && statuses.iter().all(|&s| matches!(s, 200 | 409)),
            || {
                format!(
                    "racing patches answered {statuses:?}: {:?}",
                    replies.iter().map(common::Resp::json).collect::<Vec<_>>()
                )
            },
        )?;
        let after = self
            .current(uri)
            .await?
            .ok_or("version vanished after the race")?;
        check(after["state_hash"] != json!(hash), || {
            format!("winner left the hash unchanged: {after}")
        })
    }
}

fn config(root: &Path) -> ServerConfig {
    let mut config = static_config(standard_tokens());
    let mut db_root = DbRootConfig::new(format!("file://{}", root.display()));
    db_root.allow_delete = true;
    config.fence_timing_override = Some(quick_fence());
    config.db_root = Some(db_root);
    config
}

#[test]
fn generated_http_traffic_keeps_the_model() {
    let dir = tempfile::tempdir().unwrap();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let server = rt.block_on(start(config(dir.path())));
    let c = Client::new(server.addr(), Some("alice-token"));
    let cases = AtomicUsize::new(0);
    let mut runner = TestRunner::new(Config {
        cases: 8,
        failure_persistence: None,
        ..Config::default()
    });
    let result = runner.run(&prop::collection::vec(op(), 1..12), |ops| {
        let db = format!("model{}", cases.fetch_add(1, Ordering::Relaxed));
        rt.block_on(async {
            let mut case = Case {
                c: &c,
                root: dir.path(),
                db,
                model: Model::default(),
                step: 0,
            };
            case.create().await?;
            for op in &ops {
                case.apply(op)
                    .await
                    .map_err(|e| format!("step {} {op:?}: {e}", case.step))?;
            }
            for uri in 0..URIS.len() {
                case.apply(&Op::Lookup { uri }).await?;
            }
            Ok::<(), String>(())
        })
        .map_err(TestCaseError::fail)
    });
    rt.block_on(server.shutdown());
    result.expect("the HTTP model holds");
}
