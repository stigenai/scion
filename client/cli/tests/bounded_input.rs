//! `run_captured_input` sends input then EOF, and kills a stalled child within the deadline.
#![cfg(target_os = "linux")]

use std::process::Command;
use std::time::{Duration, Instant};

mod common;
use common::run_captured_input;

#[test]
fn input_reaches_stdin() {
    for input in [&b"a\nb\n"[..], b""] {
        let out = run_captured_input(&mut Command::new("cat"), input, Duration::from_secs(10)).expect("cat");
        assert!(out.status.success());
        assert_eq!(out.stdout, input);
    }
}

#[test]
fn stalled_child_is_killed() {
    let tmp = tempfile::tempdir().expect("tmp");
    let pid_file = tmp.path().join("pid");
    let mut cmd = Command::new("sh");
    cmd.args(["-c", r#"echo $$ > "$0"; exec sleep 600"#]).arg(&pid_file);
    let start = Instant::now();
    let e = run_captured_input(&mut cmd, b"x\n", Duration::from_secs(2)).expect_err("must time out");
    assert!(start.elapsed() < Duration::from_secs(5), "{e}");
    assert!(e.contains("hangs") && e.contains("cleanup: Ok(())"), "{e}");
    let pid = std::fs::read_to_string(&pid_file).expect("pid").trim().to_string();
    assert!(
        !std::path::Path::new(&format!("/proc/{pid}")).exists(),
        "child {pid} still exists"
    );
}
