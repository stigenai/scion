//! Errors and logs of `scion` do not show option values that can hold credentials.

use std::io::{BufRead, BufReader};
use std::process::{Command, Stdio};

/// Fake secrets: one before and one after a raw `@` in a password.
const PRE: &str = "zqpre";
const POST: &str = "zqpost";
const QUERY: &str = "zqquery";

fn scion() -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_scion"));
    c.env_clear();
    c
}

/// Asserts that `c` fails, names `expect` and shows no marker on either stream.
fn fails_safely(c: &mut Command, expect: &[&str]) -> i32 {
    let out = c.output().expect("run");
    let text = String::from_utf8_lossy(&[out.stdout, out.stderr].concat()).into_owned();
    assert!(!out.status.success(), "{c:?}: {text}");
    for e in expect {
        assert!(text.contains(e), "{c:?}: no {e:?} in {text}");
    }
    for marker in [PRE, POST, QUERY] {
        assert!(!text.contains(marker), "{c:?} prints {marker}: {text}");
    }
    out.status.code().expect("exit code")
}

/// Values that no URL option accepts.
fn bad() -> [String; 2] {
    [
        format!("ftp://u:{PRE}@{POST}@host/p?password={QUERY}"),
        format!("u:{PRE}@{POST}-host?password={QUERY}"),
    ]
}

#[test]
fn redaction_meta() {
    let expect = ["--meta", "sqlite://PATH", "postgres://"];
    for v in bad() {
        let server = ["server", "--listen", "127.0.0.1:0"];
        fails_safely(scion().args(server).args(["--meta", &v]), &expect);
        fails_safely(scion().args(server).env("SCION_META", &v), &expect);
    }
}

#[test]
fn redaction_urls() {
    let server = ["server", "--listen", "127.0.0.1:0"];
    for v in bad() {
        for (flag, env) in [
            ("--event-webhook", "SCION_EVENT_WEBHOOK"),
            ("--pre-land-webhook", "SCION_PRE_LAND_WEBHOOK"),
            ("--advertise-url", "SCION_ADVERTISE_URL"),
        ] {
            let expect = [flag, "http://", "https://"];
            assert_eq!(fails_safely(scion().args(server).args([flag, &v]), &expect), 1);
            assert_eq!(fails_safely(scion().args(server).env(env, &v), &expect), 1);
        }
        let expect = ["--read-endpoint", "http://", "https://"];
        for value in [v.clone(), format!("{v}@cn-beijing")] {
            assert_eq!(
                fails_safely(scion().args(server).args(["--read-endpoint", &value]), &expect),
                2
            );
        }
        let list = format!("http://cache:7090,{v}");
        assert_eq!(
            fails_safely(scion().args(server).env("SCION_READ_ENDPOINTS", &list), &expect),
            2
        );
    }
}

/// Kills the process when the test ends.
struct Proc(std::process::Child);

impl Drop for Proc {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Starts a role and returns the fields of its "scion <role> listening" event and every line up to it.
fn start(role: &str, extra: &[&str]) -> (Proc, serde_json::Value, String) {
    let mut p = Proc(
        scion()
            .args(["--log-format", "json", role, "--listen", "127.0.0.1:0"])
            .args(extra)
            .env("SCION_LOG", "info")
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn"),
    );
    let mut lines = BufReader::new(p.0.stderr.take().expect("stderr")).lines();
    let mut seen = String::new();
    let fields = loop {
        let line = lines.next().expect("exited before listening").expect("read");
        seen.push_str(&line);
        let v: serde_json::Value = serde_json::from_str(&line).unwrap_or_default();
        if v["fields"]["message"] == format!("scion {role} listening").as_str() {
            break v["fields"].clone();
        }
    };
    std::thread::spawn(move || for _ in lines {});
    (p, fields, seen)
}

#[test]
fn redaction_cache() {
    let (_server, fields, _) = start("server", &[]);
    let upstream = format!("http://{}", fields["addr"].as_str().expect("addr"));
    let secret = |host: &str| format!("http://u:{PRE}@{POST}@{host}");
    let (second, peer1, peer2) = (secret("127.0.0.1:1"), secret("peer1:1"), secret("peer2:1"));

    let (_cache, fields, log) = start(
        "cache",
        &[
            "--upstream",
            &upstream,
            "--upstream",
            &second,
            "--advertise-url",
            "http://me:1",
            "--peer",
            &peer1,
            "--peer",
            &peer2,
        ],
    );
    assert!(fields["addr"].is_string(), "{fields}");
    assert_eq!(
        (&fields["upstreams"], &fields["peers"]),
        (&2.into(), &2.into()),
        "{fields}"
    );
    assert!(!log.contains(PRE) && !log.contains(POST), "{log}");
    // The first upstream has no marker, so look for each complete URL too.
    let event = fields.to_string();
    for url in [&upstream, &second, &peer1, &peer2] {
        assert!(!event.contains(url.as_str()), "{event}");
    }

    let (_cache, fields, _) = start("cache", &["--upstream", &upstream]);
    assert_eq!(
        (&fields["upstreams"], &fields["peers"]),
        (&1.into(), &0.into()),
        "{fields}"
    );
}

#[test]
fn redaction_cache_errors() {
    let cache = ["cache", "--listen", "127.0.0.1:0", "--upstream"];
    let unreachable = format!("http://u:{PRE}@{POST}@127.0.0.1:1");
    fails_safely(
        scion().args(cache).arg(&unreachable),
        &["cannot reach any upstream", "upstream 1"],
    );
    let invalid = format!("http://u:{PRE}@{POST}@bad host");
    fails_safely(scion().args(cache).arg(&invalid), &["invalid address"]);
}
