//! AC4: automatic client use never starts a daemon without a complete path pair (ent-3cb).
//!
//! The test process is a child subreaper. A daemon that `scn` starts is orphaned when `scn` exits,
//! so it becomes a child of the test, and `waitpid` counts it, even one that refuses at once.
//! Linux only: macOS has no subreaper. One test in this file, so no other `waitpid` competes.
#![cfg(target_os = "linux")]

use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

mod common;
use common::{Guard, fixture, run_captured, run_captured_with, serve_mem, terminate, wait_within};

fn short_root() -> (tempfile::TempDir, PathBuf) {
    let tmp = tempfile::Builder::new()
        .prefix("s")
        .tempdir_in("/tmp")
        .expect("tempdir in /tmp");
    let root = tmp.path().canonicalize().expect("canonical");
    (tmp, root)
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

/// What `stop` confirmed: `reaped` counts a child only after `waitpid` returned its status.
#[derive(Debug, Default)]
struct Stopped {
    reaped: usize,
    errors: Vec<String>,
}

/// Send `sig` to each PID, then poll each with a nonblocking `waitpid` until `deadline` ends.
/// An interrupted call retries inside the deadline. A failed signal, an unexpected error, or a
/// child that is not confirmed by then goes to `errors`. It never blocks and never panics.
fn stop(pids: &[i32], sig: rustix::process::Signal, deadline: Duration) -> Stopped {
    use rustix::io::Errno;
    use rustix::process::{Pid, WaitOptions, kill_process, waitpid};
    let end = Instant::now() + deadline;
    let mut out = Stopped::default();
    let mut left: Vec<Pid> = vec![];
    for &raw in pids {
        let Some(pid) = Pid::from_raw(raw) else {
            out.errors.push(format!("bad pid {raw}"));
            continue;
        };
        if let Err(e) = kill_process(pid, sig) {
            out.errors.push(format!("signal {raw}: {e}"));
        }
        left.push(pid);
    }
    while !left.is_empty() && Instant::now() < end {
        left.retain(|&pid| match waitpid(Some(pid), WaitOptions::NOHANG) {
            Ok(Some(_)) => {
                out.reaped += 1;
                false
            }
            Ok(None) => true,
            Err(Errno::INTR) => true,
            Err(e) => {
                out.errors.push(format!("wait {}: {e}", pid.as_raw_nonzero()));
                false
            }
        });
        if !left.is_empty() {
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    for pid in left {
        out.errors.push(format!("not confirmed: {}", pid.as_raw_nonzero()));
    }
    out
}

/// Stop and reap with SIGKILL every child of the test that is not in `keep`.
fn reap_orphans(keep: &[u32]) -> Stopped {
    let pids: Vec<i32> = children()
        .into_iter()
        .filter(|p| !keep.contains(&(*p as u32)))
        .collect();
    stop(&pids, rustix::process::Signal::KILL, Duration::from_secs(5))
}

/// Sweeps every orphan when the test ends. A failed sweep panics, unless the test already unwinds.
struct Sweep;

impl Drop for Sweep {
    fn drop(&mut self) {
        let s = reap_orphans(&[]);
        if !s.errors.is_empty() {
            if std::thread::panicking() {
                eprintln!("sweep: {:?}", s.errors);
            } else {
                panic!("sweep: {:?}", s.errors);
            }
        }
    }
}

/// Wait up to 3 s for the fixture to write the PID of its descendant to `cwd/pid`.
fn descendant_pid(cwd: &Path) -> i32 {
    let end = Instant::now() + Duration::from_secs(3);
    loop {
        if let Ok(t) = std::fs::read_to_string(cwd.join("pid"))
            && let Some(n) = t.strip_suffix('\n')
            && let Ok(pid) = n.parse()
        {
            return pid;
        }
        assert!(Instant::now() < end, "the fixture wrote no PID");
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// The capture helper. A child can exit while a descendant holds both output files open. The
/// helper then returns at once. Each stream holds its exact bytes: a late append to either file,
/// made after both lengths are known, stays out. A wait error cleans up the child while its
/// descendant lives, and keeps the wait error and any cleanup error. A child that hangs gives
/// `Err` inside the deadline. The test owns each descendant, so the sweep confirms its exit.
fn check_capture() {
    let _sweep = Sweep;
    let (_tmp, root) = short_root();

    let start = Instant::now();
    let mut cmd = fixture(&root, "sleep 600 & echo $!; echo err >&2; exit 0");
    let appended = std::cell::Cell::new(false);
    let out = run_captured_with(
        &mut cmd,
        Duration::from_secs(5),
        (rustix::process::Signal::KILL, Duration::from_secs(5)),
        |c| c.try_wait(),
        |o, e| {
            use std::io::Write;
            for (p, t) in [(o, "late-out"), (e, "late-err")] {
                let mut f = std::fs::OpenOptions::new().append(true).open(p).expect("append");
                f.write_all(t.as_bytes()).expect("late append");
            }
            appended.set(true);
        },
    )
    .expect("sh returns");
    assert!(appended.get(), "the seam ran between the lengths and the reads");
    assert!(start.elapsed() < Duration::from_secs(3), "return is bounded");
    assert!(out.status.success());
    let pids = children();
    assert_eq!(pids.len(), 1, "the test owns the descendant");
    assert_eq!(out.stdout, format!("{}\n", pids[0]).into_bytes(), "exact stdout");
    assert_eq!(out.stderr, b"err\n", "exact stderr");
    let s = reap_orphans(&[]);
    assert_eq!((s.reaped, &s.errors[..]), (1, &[][..]), "descendant reaped");

    // empty output is valid
    let out = run_captured(&mut fixture(&root, "exit 0"), Duration::from_secs(5)).expect("empty");
    assert!(out.stdout.is_empty() && out.stderr.is_empty());

    // one wait error while the child and its descendant live; the cleanup kills the child
    for (sig, ok) in [
        (rustix::process::Signal::KILL, true),
        (rustix::process::Signal::CHILD, false),
    ] {
        let _ = std::fs::remove_file(root.join("pid"));
        let mut cmd = fixture(&root, "sleep 600 & echo $! > pid; wait");
        let mut fired = false;
        let start = Instant::now();
        let err = run_captured_with(
            &mut cmd,
            Duration::from_secs(10),
            (sig, Duration::from_millis(300)),
            |_| {
                assert!(!fired, "one injected error only");
                fired = true;
                descendant_pid(&root);
                Err(std::io::Error::other("injected"))
            },
            |_, _| {},
        )
        .expect_err("a wait error is an error");
        assert!(start.elapsed() < Duration::from_secs(5), "cleanup is bounded");
        assert!(err.contains("injected"), "keeps the wait error: {err}");
        let desc = descendant_pid(&root);
        if ok {
            assert!(err.contains("cleanup: Ok(())"), "{err}");
            assert_eq!(children(), vec![desc], "the child is reaped; its descendant is adopted");
        } else {
            assert!(err.contains("not confirmed"), "keeps the cleanup error: {err}");
            assert_eq!(children().len(), 1, "the live child is still unreaped");
            // independent teardown: kill the child, then its orphaned descendant
            let s = reap_orphans(&[]);
            assert_eq!((s.reaped, &s.errors[..]), (1, &[][..]), "child reaped");
        }
        let s = reap_orphans(&[]);
        assert_eq!((s.reaped, &s.errors[..]), (1, &[][..]), "descendant reaped {desc}");
        assert!(children().is_empty(), "the owned child set is empty");
    }

    let mut cmd = fixture(&root, "exec sleep 600");
    let start = Instant::now();
    let res = run_captured(&mut cmd, Duration::from_millis(300));
    let took = start.elapsed();
    let err = res.expect_err("hang is an error");
    assert!(err.contains("hangs") && err.contains("Ok(())"), "{err}");
    assert_in_window(took, "capture timeout");
    assert!(children().is_empty(), "no survivor");
}

/// A stalled child must give its error after the 300 ms deadline and before 3 s. A premature
/// expiry fails the lower bound.
fn assert_in_window(took: Duration, what: &str) {
    assert!(took >= Duration::from_millis(300), "{what}: expired early: {took:?}");
    assert!(took < Duration::from_secs(3), "{what}: not bounded: {took:?}");
}

/// A stalled child gives a bounded error, and its guard then reaps it.
fn check_wait_bound() {
    let (_tmp, root) = short_root();
    {
        let mut g = Guard(fixture(&root, "exec sleep 600").spawn().expect("sleep"));
        let start = Instant::now();
        let res = wait_within(&mut g.0, Duration::from_millis(300));
        let took = start.elapsed();
        let e = res.expect_err("stalled");
        assert!(e.contains("not exited"), "{e}");
        assert_in_window(took, "wait timeout");
        assert!(g.0.try_wait().expect("try_wait").is_none(), "left to the guard");
    }
    assert!(children().is_empty(), "guard reaped it");
}

/// The observer itself. A short-lived and a persistent orphan are each counted once and leave
/// no survivor. A signal that does not stop the child gives a timeout inside the deadline, zero
/// confirmed reaps, and the real signal then still cleans up.
fn check_counter() {
    let (_tmp, root) = short_root();
    for script in ["true & exit 0", "sleep 600 & exit 0"] {
        let mut sh = Guard(fixture(&root, script).spawn().expect("sh"));
        wait_within(&mut sh.0, Duration::from_secs(10)).expect("sh exits");
        let start = Instant::now();
        let s = reap_orphans(&[]);
        assert_eq!((s.reaped, &s.errors[..]), (1, &[][..]), "{script}: orphan counted");
        assert!(start.elapsed() < Duration::from_secs(5), "{script}: bounded");
        assert!(children().is_empty(), "{script}: no survivor");
    }
    let sh = fixture(&root, "sleep 600 & exit 0").spawn().expect("sh");
    let mut sh = Guard(sh);
    wait_within(&mut sh.0, Duration::from_secs(10)).expect("sh exits");
    let pids = children();
    assert_eq!(pids.len(), 1, "persistent orphan");
    let start = Instant::now();
    // SIGCHLD does nothing to `sleep`: the child lives, so no exit can be confirmed
    let s = stop(&pids, rustix::process::Signal::CHILD, Duration::from_millis(300));
    assert!(start.elapsed() < Duration::from_secs(2), "timeout is bounded");
    assert_eq!(s.reaped, 0, "no false reap");
    assert!(s.errors.iter().any(|e| e.starts_with("not confirmed")), "{s:?}");
    let s = reap_orphans(&[]);
    assert_eq!((s.reaped, &s.errors[..]), (1, &[][..]), "teardown");
    assert!(children().is_empty(), "no survivor after teardown");

    // The guard boundary: a signal that does not stop the child gives an error inside the
    // deadline, and an independent kill then reaps the child.
    let mut c = fixture(&root, "exec sleep 600").spawn().expect("sleep");
    let start = Instant::now();
    let r = terminate(&mut c, rustix::process::Signal::CHILD, Duration::from_millis(300));
    assert!(start.elapsed() < Duration::from_secs(2), "terminate is bounded");
    assert!(
        r.is_err_and(|e| e.starts_with("not confirmed")),
        "ineffective signal fails"
    );
    assert!(c.try_wait().expect("try_wait").is_none(), "still alive");
    terminate(&mut c, rustix::process::Signal::KILL, Duration::from_secs(5)).expect("teardown");
    // a reaped child is a success
    terminate(&mut c, rustix::process::Signal::KILL, Duration::from_secs(1)).expect("already reaped");
}

/// Signal `child` through its saved handle, but only when the PID in the file is its own. Any
/// other value gives `Err` before a signal, so a wrong PID can never reach another process.
fn signal_if_owned(path: &Path, child: &mut Child) -> Result<(), String> {
    let text = std::fs::read_to_string(path).map_err(|e| format!("read {path:?}: {e}"))?;
    if text.trim() != child.id().to_string() {
        return Err(format!("{path:?} holds {:?}, not {}", text.trim(), child.id()));
    }
    child.kill().map_err(|e| format!("kill {}: {e}", child.id()))
}

/// A file with the PID of another sleeper is refused. Both sleepers survive the refusal.
fn check_mismatch() {
    let (_tmp, root) = short_root();
    let paths = [root.join("a.pid"), root.join("b.pid")];
    let (_holds, mut sleepers) = plant(&paths, false);
    std::fs::write(&paths[0], format!("{}\n", sleepers[1].1.0.id())).expect("other pid");
    let r = signal_if_owned(&paths[0], &mut sleepers[0].1.0);
    assert!(r.is_err(), "a wrong PID is refused");
    for s in &mut sleepers {
        assert!(s.1.0.try_wait().expect("try_wait").is_none(), "no signal sent");
    }
}

/// A harmless local reader finds each PID location on its own. A reader of a held FIFO hangs. A
/// matching PID file lets the test signal its own sleeper and no other.
fn check_probes() {
    check_mismatch();
    for fifo in [true, false] {
        let (_tmp, root) = short_root();
        let paths = [root.join("a.pid"), root.join("b.pid")];
        let (_holds, mut sleepers) = plant(&paths, fifo);
        for (i, path) in paths.iter().enumerate() {
            if fifo {
                let reader = format!("exec cat '{}'", path.display());
                let mut r = Guard(fixture(&root, &reader).spawn().expect("reader"));
                std::thread::sleep(Duration::from_millis(300));
                assert!(r.0.try_wait().expect("try_wait").is_none(), "{path:?}: read hangs");
            } else {
                signal_if_owned(path, &mut sleepers[i].1.0).expect("owned PID");
                let end = Instant::now() + Duration::from_secs(2);
                while sleepers[i].1.0.try_wait().expect("try_wait").is_none() && Instant::now() < end {
                    std::thread::sleep(Duration::from_millis(10));
                }
                for (j, s) in sleepers.iter_mut().enumerate() {
                    let dead = s.1.0.try_wait().expect("try_wait").is_some();
                    assert_eq!(dead, j <= i, "{path:?}: only its sleeper dies");
                }
            }
        }
    }
}

/// A PID file at each path: a held FIFO, or a file with the PID of a guarded test-owned sleeper.
fn plant(paths: &[PathBuf], fifo: bool) -> (Vec<std::fs::File>, Vec<(PathBuf, Guard)>) {
    let (mut holds, mut sleepers) = (vec![], vec![]);
    for p in paths {
        if fifo {
            common::mkfifo(p).expect("mkfifo");
            holds.push(
                std::fs::OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(p)
                    .expect("hold fifo"),
            );
        } else {
            // guard first: the sleeper dies even when the write fails
            let c = fixture(p.parent().expect("private dir"), "exec sleep 600")
                .spawn()
                .expect("sleep");
            let id = c.id();
            sleepers.push((p.clone(), Guard(c)));
            std::fs::write(p, format!("{id}\n")).expect("pid");
        }
    }
    (holds, sleepers)
}

#[tokio::test(flavor = "multi_thread")]
async fn automatic_connect_spawns_only_with_paths() {
    let url = serve_mem().await;
    tokio::task::spawn_blocking(move || {
        rustix::process::set_child_subreaper(Some(rustix::process::getpid())).expect("subreaper");
        let _sweep = Sweep;
        check_probes();
        check_capture();
        check_wait_bound();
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
        let s = reap_orphans(&[]);
        assert_eq!((s.reaped, &s.errors[..]), (1, &[][..]), "positive control: one daemon");

        // No complete path pair, or the daemon off: no spawn, no PID read, no signal.
        // (home, socket override, cache override, SCION_NO_DAEMON, daemon commands refuse)
        let cases = [
            (None, false, false, false, true),
            (Some("rel"), false, false, false, true),
            (Some("."), false, false, false, true),
            (Some("rel"), true, false, false, true),
            (Some("rel"), false, true, false, true),
            (Some("."), true, false, false, true),
            (None, true, false, false, true),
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
                // probe both PID locations: the implicit one and the one beside an explicit socket
                let mut pid_paths = vec![scion_daemon::pid_file(&planted)];
                if with_sock {
                    pid_paths.push(scion_daemon::pid_file(&sock));
                }
                let (_holds, mut sleepers) = plant(&pid_paths, fifo);
                let keep: Vec<u32> = sleepers.iter().map(|s| s.1.0.id()).collect();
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
                assert_eq!((spawned.reaped, &spawned.errors[..]), (0, &[][..]), "{env:?}: spawn");
                for (path, s) in sleepers.iter_mut() {
                    assert!(
                        s.0.try_wait().expect("try_wait").is_none(),
                        "{env:?}: sleeper signalled"
                    );
                    assert_eq!(std::fs::read_to_string(path).expect("pid"), format!("{}\n", s.0.id()));
                }
            }
        }
    })
    .await
    .expect("join");
}
