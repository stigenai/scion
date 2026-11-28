//! Shared by the daemon tests: a bounded, checked way to stop a child, and the server fixture.
#![allow(dead_code)]

use std::process::Child;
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
