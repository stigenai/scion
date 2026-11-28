//! AC4: automatic client use never starts a daemon without a complete path pair (ent-3cb).
//!
//! The test process is a child subreaper. A daemon that `scn` starts is orphaned when `scn` exits,
//! so it becomes a child of the test, and `waitpid` counts it, even one that refuses at once.
//! Linux only: macOS has no subreaper. One test in this file, so no other `waitpid` competes.
#![cfg(target_os = "linux")]

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use scion_api::{App, ServerConfig, serve};
use scion_store::{MemStore, MetaStore};
use tokio::net::TcpListener;

fn short_root() -> (tempfile::TempDir, PathBuf) {
    let tmp = tempfile::Builder::new()
        .prefix("s")
        .tempdir_in("/tmp")
        .expect("tempdir in /tmp");
    let root = tmp.path().canonicalize().expect("canonical");
    (tmp, root)
}

async fn serve_mem() -> String {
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

/// Run `scn doctor` and wait for scn alone. Returns its exit code.
fn doctor(cwd: &Path, env: &[(&str, &str)], url: &str) -> Option<i32> {
    let mut child = Command::new(env!("CARGO_BIN_EXE_scn"))
        .current_dir(cwd)
        .args(["doctor", "--json", "--endpoint", url])
        .env_clear()
        .envs(env.iter().copied())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn scn");
    let start = Instant::now();
    while child.try_wait().expect("try_wait").is_none() {
        assert!(start.elapsed() < Duration::from_secs(20), "scn hangs");
        std::thread::sleep(Duration::from_millis(20));
    }
    child.wait().expect("wait").code()
}

/// Reap every orphan that is a child of the test, and count them. A child of the test is a
/// process whose `/proc/<pid>/stat` names the test as parent. Each one has exited or must
/// be stopped by the caller: the wait blocks. The listing does not rely on `waitpid(-1)`, which
/// this sandbox answers with ECHILD for a reparented zombie.
fn reap_orphans() -> usize {
    let me = std::process::id();
    let mut n = 0;
    for e in std::fs::read_dir("/proc").expect("proc") {
        let Some(pid) = e
            .expect("entry")
            .file_name()
            .to_str()
            .and_then(|s| s.parse::<i32>().ok())
        else {
            continue;
        };
        let Ok(stat) = std::fs::read_to_string(format!("/proc/{pid}/stat")) else {
            continue;
        };
        // "pid (comm) S ppid ...": comm can hold spaces, so split after its closing paren
        let ppid = stat.rsplit(')').next().and_then(|t| t.split_whitespace().nth(1));
        if ppid == Some(me.to_string().as_str()) {
            n += 1;
            let pid = rustix::process::Pid::from_raw(pid).expect("nonzero pid");
            rustix::process::waitpid(Some(pid), rustix::process::WaitOptions::empty()).expect("reap");
        }
    }
    n
}

/// Reaps the test-owned `sleep` on every exit, also on a failed assertion.
struct Sleeper(std::process::Child);

impl Drop for Sleeper {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn automatic_connect_spawns_only_with_paths() {
    let url = serve_mem().await;
    tokio::task::spawn_blocking(move || {
        rustix::process::set_child_subreaper(Some(rustix::process::getpid())).expect("subreaper");

        // Positive control: complete paths and no daemon. scn starts one, and the test reaps it.
        let (_tmp, root) = short_root();
        let cwd = root.join("cwd");
        std::fs::create_dir_all(&cwd).expect("cwd");
        let sock = root.join("ok/d.sock");
        let (sock_s, cache_s) = (sock.display().to_string(), root.join("ok/cache").display().to_string());
        let env = [
            ("SCION_DAEMON_SOCKET", sock_s.as_str()),
            ("SCION_DAEMON_CACHE_DIR", cache_s.as_str()),
        ];
        assert_eq!(doctor(&cwd, &env, &url), Some(0));
        let pid: i32 = std::fs::read_to_string(scion_daemon::pid_file(&sock))
            .expect("the daemon wrote its PID")
            .trim()
            .parse()
            .expect("pid");
        let pid = rustix::process::Pid::from_raw(pid).expect("nonzero pid");
        rustix::process::kill_process(pid, rustix::process::Signal::TERM).expect("stop daemon");
        assert_eq!(reap_orphans(), 1, "positive control: one daemon spawned");

        // No complete path pair: no spawn, no PID read, no signal.
        for home in [None, Some("rel"), Some(".")] {
            for fifo in [true, false] {
                let (_tmp, root) = short_root();
                let cwd = root.join("cwd");
                std::fs::create_dir_all(&cwd).expect("cwd");
                let rel = home.unwrap_or(".");
                let planted = cwd.join(rel).join(".cache/scion/daemon.sock");
                std::fs::create_dir_all(planted.parent().expect("parent")).expect("mkdir");
                let pid_path = scion_daemon::pid_file(&planted);
                let (mut _hold, mut _sleeper) = (None, None::<Sleeper>);
                if fifo {
                    assert!(
                        Command::new("mkfifo")
                            .arg(&pid_path)
                            .status()
                            .expect("mkfifo")
                            .success()
                    );
                    _hold = Some(
                        std::fs::OpenOptions::new()
                            .read(true)
                            .write(true)
                            .open(&pid_path)
                            .expect("hold fifo"),
                    );
                } else {
                    let c = Command::new("sleep").arg("60").spawn().expect("sleep");
                    std::fs::write(&pid_path, format!("{}\n", c.id())).expect("pid");
                    _sleeper = Some(Sleeper(c));
                }
                // the sleeper is a child of the test: keep it out of the count
                let env: Vec<(&str, &str)> = home.map(|h| ("HOME", h)).into_iter().collect();
                assert_eq!(doctor(&cwd, &env, &url), Some(0), "{env:?}");
                if let Some(s) = _sleeper.as_mut() {
                    assert!(
                        s.0.try_wait().expect("try_wait").is_none(),
                        "{env:?}: sleeper signalled"
                    );
                    assert_eq!(
                        std::fs::read_to_string(&pid_path).expect("pid"),
                        format!("{}\n", s.0.id())
                    );
                }
                drop(_sleeper);
                assert_eq!(reap_orphans(), 0, "{env:?}: no daemon spawned");
            }
        }
    })
    .await
    .expect("join");
}
