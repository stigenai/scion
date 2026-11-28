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

/// Kills and reaps its child on every exit, also on a failed assertion or a timeout.
struct Guard(std::process::Child);

impl Drop for Guard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Run `scn <args>` and wait for scn alone, for at most 20 s. A scn that hangs is killed and
/// reaped before the test fails. Returns its exit code.
fn scn(cwd: &Path, env: &[(&str, &str)], args: &[&str]) -> Option<i32> {
    let child = Command::new(env!("CARGO_BIN_EXE_scn"))
        .current_dir(cwd)
        .args(args)
        .env_clear()
        .envs(env.iter().copied())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn scn");
    let mut g = Guard(child);
    let start = Instant::now();
    while g.0.try_wait().expect("try_wait").is_none() {
        assert!(start.elapsed() < Duration::from_secs(20), "scn hangs: {args:?}");
        std::thread::sleep(Duration::from_millis(20));
    }
    g.0.wait().expect("wait").code()
}

fn doctor(cwd: &Path, env: &[(&str, &str)], url: &str) -> Option<i32> {
    scn(cwd, env, &["doctor", "--json", "--endpoint", url])
}

/// The PIDs of the processes that are children of the test, found in `/proc/<pid>/stat`.
fn children() -> Vec<i32> {
    let me = std::process::id().to_string();
    let mut v = vec![];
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
        if ppid == Some(me.as_str()) {
            v.push(pid);
        }
    }
    v
}

/// Stop and reap every child of the test that is not in `keep`, and count them. SIGKILL comes
/// first, so the wait cannot block on a survivor. The listing does not rely on `waitpid(-1)`,
/// which this sandbox answers with ECHILD for a reparented zombie.
fn reap_orphans(keep: &[u32]) -> usize {
    let mut n = 0;
    for pid in children() {
        if keep.contains(&(pid as u32)) {
            continue;
        }
        n += 1;
        let pid = rustix::process::Pid::from_raw(pid).expect("nonzero pid");
        let _ = rustix::process::kill_process(pid, rustix::process::Signal::KILL);
        let _ = rustix::process::waitpid(Some(pid), rustix::process::WaitOptions::empty());
    }
    n
}

/// Sweeps every orphan when the test ends, also after a failed assertion.
struct Sweep;

impl Drop for Sweep {
    fn drop(&mut self) {
        reap_orphans(&[]);
    }
}

/// The counter itself: a short-lived orphan is counted, and a persistent one is counted,
/// stopped and reaped with no survivor, within a bounded time.
fn check_counter() {
    for script in ["true & exit 0", "sleep 600 & exit 0"] {
        let mut sh = Command::new("sh").args(["-c", script]).spawn().expect("sh");
        sh.wait().expect("sh exits");
        let start = Instant::now();
        assert_eq!(reap_orphans(&[]), 1, "{script}: orphan counted");
        assert!(start.elapsed() < Duration::from_secs(5), "{script}: bounded");
        assert!(children().is_empty(), "{script}: no survivor");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn automatic_connect_spawns_only_with_paths() {
    let url = serve_mem().await;
    tokio::task::spawn_blocking(move || {
        rustix::process::set_child_subreaper(Some(rustix::process::getpid())).expect("subreaper");
        let _sweep = Sweep;
        check_counter();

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
        assert!(children().contains(&pid), "the PID is an adopted child of the test");
        assert_eq!(reap_orphans(&[]), 1, "positive control: one daemon spawned");

        // No complete path pair, or the daemon off: no spawn, no PID read, no signal.
        // (home, socket override, cache override, SCION_NO_DAEMON, daemon commands refuse)
        let cases = [
            (None, false, false, false, true),
            (Some("rel"), false, false, false, true),
            (Some("."), false, false, false, true),
            (Some("rel"), true, false, false, true),
            (Some("rel"), false, true, false, true),
            (Some("abs"), false, false, true, false),
        ];
        for (home, with_sock, with_cache, no_daemon, refuses) in cases {
            for fifo in [true, false] {
                let (_tmp, root) = short_root();
                let cwd = root.join("cwd");
                std::fs::create_dir_all(&cwd).expect("cwd");
                let abs_home = root.join("home").display().to_string();
                let home = home.map(|h| if h == "abs" { abs_home.as_str() } else { h });
                let over = root.join("over");
                let (sock, cache) = (over.join("d.sock"), over.join("cache"));
                let (sock_s, cache_s) = (sock.display().to_string(), cache.display().to_string());
                let mut env: Vec<(&str, &str)> = home.map(|h| ("HOME", h)).into_iter().collect();
                if with_sock {
                    env.push(("SCION_DAEMON_SOCKET", &sock_s));
                }
                if with_cache {
                    env.push(("SCION_DAEMON_CACHE_DIR", &cache_s));
                }
                if no_daemon {
                    env.push(("SCION_NO_DAEMON", "1"));
                }
                let planted = match home {
                    Some(h) if Path::new(h).is_absolute() => PathBuf::from(h),
                    h => cwd.join(h.unwrap_or(".")),
                }
                .join(".cache/scion/daemon.sock");
                std::fs::create_dir_all(planted.parent().expect("parent")).expect("mkdir");
                std::fs::create_dir_all(&over).expect("mkdir");
                let pid_path = scion_daemon::pid_file(if with_sock { &sock } else { &planted });
                let (mut _hold, mut _sleeper) = (None, None::<Guard>);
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
                    // guard first: the sleeper dies even when the write fails
                    let c = Command::new("sleep").arg("600").spawn().expect("sleep");
                    let id = c.id();
                    _sleeper = Some(Guard(c));
                    std::fs::write(&pid_path, format!("{id}\n")).expect("pid");
                }
                let keep: Vec<u32> = _sleeper.iter().map(|s| s.0.id()).collect();
                let mut codes = vec![doctor(&cwd, &env, &url)];
                if refuses {
                    for args in [&["daemon", "run"][..], &["daemon", "status"], &["daemon", "stop"]] {
                        codes.push(scn(&cwd, &env, args));
                    }
                }
                // count and stop every unexpected child before any assertion
                let spawned = reap_orphans(&keep);
                assert_eq!(codes[0], Some(0), "{env:?}: doctor");
                if refuses {
                    assert_eq!(&codes[1..], &[Some(2); 3], "{env:?}: daemon commands refuse");
                }
                assert_eq!(spawned, 0, "{env:?}: no daemon spawned");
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
            }
        }
    })
    .await
    .expect("join");
}
