#![allow(clippy::unwrap_used)]

mod common;

use std::path::Path;
use std::process::Output;

use common::{SCN_DEADLINE, run_captured, scn_cmd, serve_mem};
use serde_json::Value;

fn scn(dir: &Path, args: &[&str]) -> Output {
    run_captured(scn_cmd(dir, &[("SCION_NO_DAEMON", "1")]).args(args), SCN_DEADLINE).expect("run scn")
}

fn stdout(dir: &Path, args: &[&str]) -> Vec<u8> {
    let out = scn(dir, args);
    assert!(
        out.status.success(),
        "{args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    out.stdout
}

#[tokio::test]
async fn short_revision_commands() {
    let endpoint = serve_mem().await;
    tokio::task::spawn_blocking(move || {
        let tmp = tempfile::tempdir().unwrap();
        stdout(tmp.path(), &["clone", "app", "--endpoint", &endpoint]);
        let dir = tmp.path().join("app");
        for (message, contents) in [("first", "one\ntwo\n"), ("second", "one\nthree\n")] {
            std::fs::write(dir.join("f"), contents).unwrap();
            stdout(&dir, &["commit", "-m", message, "--author", "Ada <a@x>"]);
            stdout(&dir, &["land"]);
        }

        let history: Value = serde_json::from_slice(&stdout(&dir, &["log", "--json"])).unwrap();
        let a = history["entries"][1]["id"].as_str().unwrap();
        let b = history["entries"][0]["id"].as_str().unwrap();
        let oneline = String::from_utf8(stdout(&dir, &["log", "--oneline"])).unwrap();
        let blame = String::from_utf8(stdout(&dir, &["blame", "f"])).unwrap();
        let short_a = oneline.lines().nth(1).unwrap().split_whitespace().next().unwrap();
        let short_b = blame.lines().nth(1).unwrap().split_whitespace().next().unwrap();
        assert_eq!(short_a, &a[..12]);
        assert_eq!(short_b, &b[..12]);
        assert_ne!(short_a, short_b);

        let missing = ["c10000000000", "c11111111111", "c12222222222"]
            .into_iter()
            .find(|id| *id != short_a && *id != short_b)
            .unwrap();
        for (full, short, absent) in [
            (
                vec!["diff", "--name-only", &format!("{a}..{b}")],
                vec!["diff", "--name-only", &format!("{short_a}..{short_b}")],
                vec!["diff", "--name-only", &format!("{missing}..{b}")],
            ),
            (
                vec!["diff", "--name-only", &format!("{a}..{b}")],
                vec!["diff", "--name-only", &format!("{short_a}..{short_b}")],
                vec!["diff", "--name-only", &format!("{a}..{missing}")],
            ),
            (vec!["show", a], vec!["show", short_a], vec!["show", missing]),
            (vec!["log", a], vec!["log", short_a], vec!["log", missing]),
            (
                vec!["cat", &format!("{a}:f")],
                vec!["cat", &format!("{short_a}:f")],
                vec!["cat", &format!("{missing}:f")],
            ),
            (
                vec!["blame", &format!("{b}:f")],
                vec!["blame", &format!("{short_b}:f")],
                vec!["blame", &format!("{missing}:f")],
            ),
        ] {
            let expected = stdout(&dir, &full);
            assert_eq!(scn(&dir, &absent).status.code(), Some(1), "{absent:?}");
            assert_eq!(stdout(&dir, &short), expected, "{short:?}");
        }
        assert_eq!(stdout(&dir, &["cat", &format!("{short_a}:f")]), b"one\ntwo\n");
    })
    .await
    .unwrap();
}
