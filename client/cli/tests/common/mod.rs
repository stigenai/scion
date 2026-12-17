//! Shared by the daemon tests: a bounded, checked way to stop a child, and the server fixture.
#![allow(dead_code)]

use std::io::{Read, Write};
use std::path::Path;
use std::process::{Child, Command, ExitStatus, Output, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use rustix::process::{Pid, Signal, kill_process};
use scion_api::{App, ServerConfig, serve};
use scion_store::{MemStore, MetaStore};
use tokio::net::TcpListener;

/// Send `sig` to the child, then poll `try_wait` until `deadline` ends. `Ok` only when the child
/// has exited and is reaped. A failed signal, a failed wait or a child that lives past the
/// deadline gives `Err`. It never blocks and never panics.
pub fn terminate(child: &mut Child, sig: Signal, deadline: Duration) -> Result<(), String> {
    let id = child.id();
    match child.try_wait() {
        Ok(Some(_)) => return Ok(()),
        Ok(None) => {}
        Err(e) => return Err(format!("wait {id}: {e}")),
    }
    let pid = Pid::from_raw(id as i32).ok_or_else(|| format!("bad pid {id}"))?;
    kill_process(pid, sig).map_err(|e| format!("signal {id}: {e}"))?;
    let end = Instant::now() + deadline;
    loop {
        match child.try_wait() {
            Ok(Some(_)) => return Ok(()),
            Ok(None) if Instant::now() < end => std::thread::sleep(Duration::from_millis(10)),
            Ok(None) => return Err(format!("not confirmed: {id}")),
            Err(e) => return Err(format!("wait {id}: {e}")),
        }
    }
}

/// Kills and reaps its child on every exit, within 5 s. A failure panics, unless the thread
/// already unwinds: then it prints the failure, so the first failure stays visible.
pub struct Guard(pub Child);

impl Drop for Guard {
    fn drop(&mut self) {
        if let Err(e) = terminate(&mut self.0, Signal::KILL, Duration::from_secs(5)) {
            if std::thread::panicking() {
                eprintln!("cleanup failed: {e}");
            } else {
                panic!("cleanup failed: {e}");
            }
        }
    }
}

/// Poll `try_wait` until `deadline` ends. A child that lives past it gives `Err` and stays
/// alive, so the caller's `Guard` still owns its teardown.
pub fn wait_within(child: &mut Child, deadline: Duration) -> Result<ExitStatus, String> {
    let (id, end) = (child.id(), Instant::now() + deadline);
    loop {
        match child.try_wait() {
            Ok(Some(s)) => return Ok(s),
            Ok(None) if Instant::now() < end => std::thread::sleep(Duration::from_millis(10)),
            Ok(None) => return Err(format!("{id} not exited after {deadline:?}")),
            Err(e) => return Err(format!("wait {id}: {e}")),
        }
    }
}

/// The only `PATH` a fixture child gets. The caller's `PATH` never reaches it.
pub const SYS_PATH: &str = "/usr/bin:/bin";

/// Give `c` the fixture setup: a cleared environment but `PATH=SYS_PATH`, the private directory
/// `cwd`, and null streams. A caller sets its own streams and variables after this.
pub fn isolate<'a>(c: &'a mut Command, cwd: &Path) -> &'a mut Command {
    c.env_clear()
        .env("PATH", SYS_PATH)
        .current_dir(cwd)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
}

/// A fixture command for a system tool, set up by `isolate`.
pub fn tool(cwd: &Path, program: &str) -> Command {
    let mut c = Command::new(program);
    isolate(&mut c, cwd);
    c
}

/// Absolute path to the `scn` binary so commands that change `current_dir` still find it
/// when `CARGO_BIN_EXE_scn` is a relative runfiles path (e.g. under Bazel).
pub fn scn_bin() -> &'static Path {
    static BIN: std::sync::OnceLock<std::path::PathBuf> = std::sync::OnceLock::new();
    BIN.get_or_init(|| {
        let p = std::path::PathBuf::from(env!("CARGO_BIN_EXE_scn"));
        if p.is_absolute() {
            p
        } else {
            std::env::current_dir().expect("cwd").join(p)
        }
    })
}

/// A `scn` command set up by `isolate`, then with `env` applied.
pub fn scn_cmd(cwd: &Path, env: &[(&str, &str)]) -> Command {
    let mut c = Command::new(scn_bin());
    isolate(&mut c, cwd).envs(env.iter().copied());
    c
}

/// Probe each fixture constructor with a child that prints its `PATH`, a variable only the
/// caller has (`CARGO_MANIFEST_DIR`) and its cwd. Also pass a path with a space and a quote as
/// one argument.
pub fn check_isolation() {
    assert!(
        std::env::var_os("CARGO_MANIFEST_DIR").is_some(),
        "the caller has the sentinel"
    );
    let tmp = tempfile::Builder::new()
        .prefix("p")
        .tempdir_in("/tmp")
        .expect("tempdir");
    let root = tmp.path().canonicalize().expect("canonical");
    let dir = root.join("a b'c");
    std::fs::create_dir(&dir).expect("dir");
    let probe = r#"printf '%s\n%s\n%s\n' "$PATH" "${CARGO_MANIFEST_DIR-absent}" "$PWD""#;
    let want = format!("{SYS_PATH}\nabsent\n{}\n", dir.display());
    let mut shell = Command::new("/bin/sh");
    isolate(&mut shell, &dir);
    shell.args(["-c", probe]);
    let mut made = [fixture(&dir, probe), tool(&dir, "/bin/sh"), shell];
    made[1].args(["-c", probe]);
    for c in &mut made {
        let out = run_captured(c, Duration::from_secs(5)).expect("probe");
        assert_eq!(String::from_utf8_lossy(&out.stdout), want);
    }
    let file = dir.join("it's here");
    std::fs::write(&file, "ok").expect("file");
    let mut cat = fixture(&dir, r#"exec cat "$0""#);
    let out = run_captured(cat.arg(&file), Duration::from_secs(5)).expect("cat");
    assert_eq!(out.stdout, b"ok");
    // scn gets the same setup: `--version` needs nothing from the environment
    let mut scn = scn_cmd(&dir, &[("SCION_NO_DAEMON", "1")]);
    assert!(
        run_captured(scn.arg("--version"), Duration::from_secs(15))
            .expect("scn")
            .status
            .success()
    );
}

/// A fixture command: `sh -c script` through `tool`.
pub fn fixture(cwd: &Path, script: &str) -> Command {
    let mut c = tool(cwd, "/bin/sh");
    c.args(["-c", script]);
    c
}

/// Run `mkfifo <path>` in the private directory of `path` and wait for it, for at most 10 s. A
/// stalled `mkfifo` is killed and reaped.
pub fn mkfifo(path: &Path) -> Result<(), String> {
    let dir = path.parent().ok_or("no parent directory")?;
    let mut g = Guard(tool(dir, "mkfifo").arg(path).spawn().map_err(|e| e.to_string())?);
    let st = wait_within(&mut g.0, Duration::from_secs(10))?;
    st.success()
        .then_some(())
        .ok_or_else(|| format!("mkfifo {path:?}: {st}"))
}

/// Run `cmd` with null stdin and its output in two temporary files. Wait for the child alone, for
/// at most `deadline`. A descendant that holds the files open cannot delay the return. After the
/// child exits, the function records both file lengths. It then reads each file through a new
/// handle, up to its length. A later append never enters the result. On a timeout or a wait
/// error, it kills and reaps the child and returns `Err`.
pub fn run_captured(cmd: &mut Command, deadline: Duration) -> Result<Output, String> {
    run_captured_with(
        cmd,
        deadline,
        (Signal::KILL, Duration::from_secs(5)),
        |c| c.try_wait(),
        |_, _| {},
    )
}

/// `run_captured` with a test seam. `wait` replaces `try_wait`. `before_read` gets both file
/// paths after the lengths are known and before the reads. `cleanup` is the signal and deadline
/// for a failed wait or a timeout. The `Err` text keeps the first error and the cleanup result.
pub fn run_captured_with(
    cmd: &mut Command,
    deadline: Duration,
    cleanup: (Signal, Duration),
    wait: impl FnMut(&mut Child) -> std::io::Result<Option<ExitStatus>>,
    before_read: impl FnOnce(&Path, &Path),
) -> Result<Output, String> {
    capture(cmd, Stdio::null(), deadline, cleanup, wait, before_read)
}

/// The 30 s limit for one scn call in a test. It stops a hang. It is not a speed check.
pub const SCN_DEADLINE: Duration = Duration::from_secs(30);

fn capture(
    cmd: &mut Command,
    stdin: Stdio,
    deadline: Duration,
    cleanup: (Signal, Duration),
    mut wait: impl FnMut(&mut Child) -> std::io::Result<Option<ExitStatus>>,
    before_read: impl FnOnce(&Path, &Path),
) -> Result<Output, String> {
    let out_f = tempfile::NamedTempFile::new().map_err(|e| e.to_string())?;
    let err_f = tempfile::NamedTempFile::new().map_err(|e| e.to_string())?;
    let mut child = cmd
        .stdin(stdin)
        .stdout(out_f.reopen().map_err(|e| e.to_string())?)
        .stderr(err_f.reopen().map_err(|e| e.to_string())?)
        .spawn()
        .map_err(|e| e.to_string())?;
    let end = Instant::now() + deadline;
    let status = loop {
        match wait(&mut child) {
            Ok(Some(s)) => break s,
            Ok(None) if Instant::now() < end => std::thread::sleep(Duration::from_millis(10)),
            Ok(None) => {
                let r = terminate(&mut child, cleanup.0, cleanup.1);
                return Err(format!("hangs after {deadline:?}; cleanup: {r:?}"));
            }
            Err(e) => {
                let r = terminate(&mut child, cleanup.0, cleanup.1);
                return Err(format!("wait: {e}; cleanup: {r:?}"));
            }
        }
    };
    let len = |f: &tempfile::NamedTempFile| std::fs::metadata(f.path()).map(|m| m.len()).map_err(|e| e.to_string());
    let (out_len, err_len) = (len(&out_f)?, len(&err_f)?);
    before_read(out_f.path(), err_f.path());
    let read = |f: &tempfile::NamedTempFile, n: u64| {
        let mut v = vec![];
        std::fs::File::open(f.path())
            .and_then(|h| h.take(n).read_to_end(&mut v))
            .map(|_| v)
            .map_err(|e| e.to_string())
    };
    Ok(Output {
        status,
        stdout: read(&out_f, out_len)?,
        stderr: read(&err_f, err_len)?,
    })
}

/// `run_captured` with `input` on stdin, then EOF. The input comes from a temporary file that the
/// child reads through its own handle, so a child that never reads cannot block the test.
pub fn run_captured_input(cmd: &mut Command, input: &[u8], deadline: Duration) -> Result<Output, String> {
    let mut f = tempfile::NamedTempFile::new().map_err(|e| e.to_string())?;
    f.write_all(input).map_err(|e| e.to_string())?;
    let stdin = Stdio::from(f.reopen().map_err(|e| e.to_string())?);
    capture(
        cmd,
        stdin,
        deadline,
        (Signal::KILL, Duration::from_secs(5)),
        |c| c.try_wait(),
        |_, _| {},
    )
}

pub async fn serve_mem() -> String {
    let store = Arc::new(MemStore::new());
    store.create_repo("app").await.expect("repo");
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let url = format!("http://{}", listener.local_addr().expect("addr"));
    let app = App {
        config: Arc::new(ServerConfig::default()),
        meta: store.clone(),
        blobs: store,
    };
    tokio::spawn(serve(listener, app, std::future::pending()));
    url
}
