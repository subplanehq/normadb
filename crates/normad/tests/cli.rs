//! The `normad` maintenance subcommands, run as a real process.
#![expect(
    clippy::expect_used,
    clippy::panic,
    reason = "test harness code outside `#[test]` fns: a failed step must abort the test"
)]

use std::process::Command;

use serde_json::Value;

const LEGAL: &str = include_str!("../../../packs/legal.pack.toml");

fn normad(args: &[&str]) -> (i32, Value) {
    let out = Command::new(env!("CARGO_BIN_EXE_normad"))
        .args(args)
        .env("NORMAD_LOG", "warn")
        .output()
        .expect("run normad");
    let stdout = String::from_utf8_lossy(&out.stdout);
    let v = serde_json::from_str(&stdout).unwrap_or_else(|e| {
        panic!(
            "stdout is not JSON ({e}): {stdout}\nstderr: {}",
            String::from_utf8_lossy(&out.stderr)
        )
    });
    (out.status.code().unwrap_or(-1), v)
}

#[test]
fn init_verify_check_repair_compact_gc() {
    let dir = tempfile::tempdir().unwrap();
    let pack = dir.path().join("legal.pack.toml");
    std::fs::write(&pack, LEGAL).unwrap();
    let url = format!("file://{}", dir.path().join("db").display());

    let (code, init) = normad(&[
        "init",
        "--storage",
        &url,
        "--pack",
        pack.to_str().unwrap(),
        "--settings",
        r#"{"hidden_context": "flag"}"#,
    ]);
    assert_eq!(code, 0);
    assert_eq!(init["tx"], 1);
    assert_eq!(init["pack"]["id"], "legal");

    let (code, report) = normad(&["verify", "--storage", &url]);
    assert_eq!(code, 0, "{report}");
    assert_eq!(report["passed"], true);
    assert_eq!(report["checks"].as_array().unwrap().len(), 5);

    let (code, report) = normad(&["verify", "--storage", &url, "--checks", "chain,files"]);
    assert_eq!(code, 0);
    assert_eq!(report["checks"].as_array().unwrap().len(), 2);

    let (code, report) = normad(&["check", "--storage", &url]);
    assert_eq!(code, 0);
    assert_eq!(report["checks"][0]["check"], "invariants");

    let (code, report) = normad(&["compact", "--storage", &url, "--all"]);
    assert_eq!(code, 0);
    assert_eq!(
        report["compacted"], false,
        "an empty database has nothing to compact"
    );

    let (code, report) = normad(&["repair", "--storage", &url]);
    assert_eq!(code, 0, "{report}");
    assert_eq!(report["repaired"], serde_json::json!([]), "{report}");
    assert!(report["manifest_sha256"].is_null(), "{report}");

    let (code, plan) = normad(&["gc", "--storage", &url, "--plan"]);
    assert_eq!(code, 0);
    assert!(plan["plan"].is_object(), "{plan}");
    let (code, sweep) = normad(&["gc", "--storage", &url, "--sweep"]);
    assert_eq!(code, 0);
    assert!(sweep["deleted"].is_array(), "{sweep}");

    let manifests = dir.path().join("db").join("manifests");
    let mut newest = std::fs::read_dir(&manifests)
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect::<Vec<_>>();
    newest.sort();
    let head = newest.last().unwrap();
    std::fs::write(head, b"{\"truncated\": ").unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_normad"))
        .args(["verify", "--storage", &url, "--checks", "chain"])
        .env("NORMAD_LOG", "off")
        .output()
        .unwrap();
    assert_ne!(out.status.code(), Some(0));
}
