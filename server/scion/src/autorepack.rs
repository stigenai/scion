//! Repacking on its own (`scion server`): now and then the server checks how much was written to
//! the object store since the last repack, and repacks when it is a lot (after a large import), or
//! when a day (`--repack-every`) has passed and anything was written. One node repacks at a time.
//! A repack folds in only what was written since the last one, its cost following the writes;
//! once a week (`--repack-full-every`) it is a full one, which also stores older versions as
//! deltas.

use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime};

use futures::FutureExt;
use scion_store::MetaStore;
use scion_store_blob::ObjectBlobStore;

use crate::repack::{RepackOptions, repack_with_progress};

/// Below this, a scheduled repack is skipped: there is nothing worth rewriting everything for.
const MIN_NEW_BYTES: u64 = 1 << 20;
/// The lease that keeps nodes from repacking at once, and how long it lasts unless renewed.
const LEASE_SCOPE: &str = "admin/repack";
const LEASE_TTL: Duration = Duration::from_secs(600);
/// How long an automatic repack may go without progress before being cancelled so the lease is released.
const STALL_TIMEOUT: Duration = LEASE_TTL;
/// Hard ceiling on a single automatic repack so a livelocked run cannot renew the lease forever.
const MAX_REPACK_DURATION: Duration = Duration::from_secs(6 * 3600);
/// Maximum consecutive automatic repack failures before stopping the background loop.
const MAX_CONSECUTIVE_FAILURES: u32 = 5;
/// Ceiling on exponential backoff between failed automatic repack attempts.
const MAX_FAILURE_BACKOFF: Duration = Duration::from_secs(4 * 3600);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Schedule {
    /// How often to look.
    pub check: Duration,
    /// Repack when this much was written since the last repack; 0: never for this reason.
    pub after_bytes: u64,
    /// Repack when this long has passed since the last one and anything was written; zero: never.
    pub every: Duration,
    /// A repack is a full one when this long has passed since the last full one; zero: always.
    pub full_every: Duration,
}

impl Schedule {
    pub fn enabled(&self) -> bool {
        self.after_bytes > 0 || !self.every.is_zero()
    }

    /// Whether a due repack should be a full one, given when the last full one started.
    pub fn full(&self, last_full: Option<SystemTime>, now: SystemTime) -> bool {
        self.full_every.is_zero()
            || last_full.is_none_or(|t| now.duration_since(t).unwrap_or_default() >= self.full_every)
    }

    /// Why a repack is due, given when the last one was and what was written since.
    pub fn due(&self, last: Option<SystemTime>, written: u64, now: SystemTime) -> Option<String> {
        if self.after_bytes > 0 && written >= self.after_bytes {
            return Some(format!("{} written since the last repack", mib(written)));
        }
        let age = last.map(|t| now.duration_since(t).unwrap_or_default());
        if !self.every.is_zero() && written >= MIN_NEW_BYTES && age.is_none_or(|a| a >= self.every) {
            return Some(match age {
                Some(a) => format!("{} since the last repack, {} written", hours(a), mib(written)),
                None => format!("never repacked, {} written", mib(written)),
            });
        }
        None
    }
}

fn mib(bytes: u64) -> String {
    format!("{:.1} MiB", bytes as f64 / f64::from(1 << 20))
}

fn hours(d: Duration) -> String {
    format!("{:.1}h", d.as_secs_f64() / 3600.0)
}

/// Runs the schedule until the process exits or consecutive failures hit [`MAX_CONSECUTIVE_FAILURES`].
pub fn spawn(meta: Arc<dyn MetaStore>, objects: Arc<ObjectBlobStore>, schedule: Schedule) {
    let holder = format!("repack-{}-{}", std::process::id(), rand_suffix());
    tokio::spawn(async move {
        run_loop(schedule.check, MAX_CONSECUTIVE_FAILURES, MAX_FAILURE_BACKOFF, || {
            check(&meta, &objects, &schedule, &holder)
        })
        .await;
    });
}

fn failure_backoff(base: Duration, consecutive_failures: u32, max_backoff: Duration) -> Duration {
    let mult = 1u32.checked_shl(consecutive_failures).unwrap_or(u32::MAX);
    base.saturating_mul(mult).min(max_backoff.max(base))
}

async fn run_loop<F, Fut>(check_interval: Duration, max_consecutive_failures: u32, max_backoff: Duration, mut step: F)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = anyhow::Result<bool>>,
{
    let mut consecutive_failures = 0u32;
    let mut delay = check_interval;
    loop {
        // Wait before the first check as well so the server can settle first.
        tokio::time::sleep(delay).await;
        match step().await {
            Ok(_) => {
                consecutive_failures = 0;
                delay = check_interval;
            }
            Err(e) => {
                consecutive_failures = consecutive_failures.saturating_add(1);
                if consecutive_failures >= max_consecutive_failures {
                    tracing::error!(
                        error = %e,
                        failures = consecutive_failures,
                        "automatic repack stopped after consecutive failures; run `scion admin repack` or restart after resolving the underlying error"
                    );
                    break;
                }
                delay = failure_backoff(check_interval, consecutive_failures, max_backoff);
                tracing::warn!(
                    error = %e,
                    failures = consecutive_failures,
                    max_failures = max_consecutive_failures,
                    retry_in_s = delay.as_secs(),
                    "automatic repack failed; backing off before retry"
                );
            }
        }
    }
}

fn rand_suffix() -> u64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |d| u64::from(d.subsec_nanos()))
}

/// One look: repacks when due and no other node is repacking. Whether it repacked.
pub async fn check(
    meta: &Arc<dyn MetaStore>,
    objects: &ObjectBlobStore,
    schedule: &Schedule,
    holder: &str,
) -> anyhow::Result<bool> {
    let last = objects.last_repack().await?;
    let written = objects.written_since(last.as_ref()).await?;
    let now = SystemTime::now();
    let Some(reason) = schedule.due(last.as_ref().map(|m| m.started), written, now) else {
        return Ok(false);
    };
    let full = schedule.full(last.as_ref().and_then(|m| m.full), now);
    let ttl = i64::try_from(LEASE_TTL.as_millis()).unwrap_or(i64::MAX);
    let lease = meta.acquire_lease(LEASE_SCOPE, holder, ttl, now_ms()).await?;
    if lease.holder != holder {
        tracing::debug!(holder = %lease.holder, "another node is repacking");
        return Ok(false);
    }
    tracing::info!(%reason, kind = if full { "full" } else { "incremental" }, "repacking");
    let started = std::time::Instant::now();
    let opts = RepackOptions {
        repos: Vec::new(),
        prune_after: Duration::from_secs(3600),
        dry_run: false,
        incremental: !full,
    };
    let progress = Arc::new(AtomicU64::new(0));
    let report = run_leased(
        meta,
        holder,
        LEASE_TTL,
        STALL_TIMEOUT,
        MAX_REPACK_DURATION,
        progress.clone(),
        repack_with_progress(meta, objects, &opts, Some(progress.as_ref())),
    )
    .await?;
    for line in report.lines(false) {
        tracing::info!(elapsed_s = started.elapsed().as_secs(), "{line}");
    }
    Ok(true)
}

async fn run_leased<T, F>(
    meta: &Arc<dyn MetaStore>,
    holder: &str,
    lease_ttl: Duration,
    stall_timeout: Duration,
    max_duration: Duration,
    progress: Arc<AtomicU64>,
    work: F,
) -> anyhow::Result<T>
where
    F: Future<Output = anyhow::Result<T>>,
{
    let ttl = i64::try_from(lease_ttl.as_millis()).unwrap_or(i64::MAX);
    let renew_every = (lease_ttl / 3).max(Duration::from_millis(1));
    let started = tokio::time::Instant::now();
    // Renew the lease while the repack makes progress, aborting on stall, timeout, or lost lease.
    let watchdog = async {
        let mut last_progress = progress.load(Ordering::Relaxed);
        let mut last_progress_at = started;
        let mut last_renewed = started;
        let mut renew_at = started + renew_every;
        let max_deadline = started + max_duration;
        loop {
            let now = tokio::time::Instant::now();
            let cur = progress.load(Ordering::Relaxed);
            if cur != last_progress {
                last_progress = cur;
                last_progress_at = now;
            }
            let stall_deadline = last_progress_at + stall_timeout;
            if now >= stall_deadline {
                return anyhow::anyhow!(
                    "automatic repack stalled for {}s without progress",
                    stall_timeout.as_secs()
                );
            }
            if now >= max_deadline {
                return anyhow::anyhow!(
                    "automatic repack exceeded maximum duration of {}s",
                    max_duration.as_secs()
                );
            }
            let next = renew_at.min(stall_deadline).min(max_deadline);
            tokio::time::sleep_until(next).await;
            let now = tokio::time::Instant::now();
            let cur = progress.load(Ordering::Relaxed);
            if cur != last_progress {
                last_progress = cur;
                last_progress_at = now;
            }
            if now >= last_progress_at + stall_timeout {
                return anyhow::anyhow!(
                    "automatic repack stalled for {}s without progress",
                    stall_timeout.as_secs()
                );
            }
            if now >= max_deadline {
                return anyhow::anyhow!(
                    "automatic repack exceeded maximum duration of {}s",
                    max_duration.as_secs()
                );
            }
            if now >= renew_at {
                match meta.acquire_lease(LEASE_SCOPE, holder, ttl, now_ms()).await {
                    Ok(lease) if lease.holder != holder => {
                        return anyhow::anyhow!("lost repack lease to {}", lease.holder);
                    }
                    Ok(_) => {
                        last_renewed = now;
                    }
                    Err(e) => {
                        tracing::warn!(error = %e, "renewing the repack lease");
                        if now >= last_renewed + lease_ttl {
                            return anyhow::anyhow!("failed to renew repack lease before expiry: {e}");
                        }
                    }
                }
                renew_at = now + renew_every;
            }
        }
    };
    let result = tokio::select! {
        r = AssertUnwindSafe(work).catch_unwind() => match r {
            Ok(res) => res,
            Err(_) => Err(anyhow::anyhow!("automatic repack panicked")),
        },
        err = watchdog => Err(err),
    };
    // `work` has already been dropped before the lease is released.
    if let Err(e) = meta.release_lease(LEASE_SCOPE, holder).await {
        tracing::warn!(error = %e, "releasing the repack lease");
    }
    result
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use scion_object::ObjectId;
    use scion_store::{BlobStore, MemStore};

    #[tokio::test]
    async fn spawned_schedule_repacks_on_its_own() {
        let dir = tempfile::tempdir().expect("tempdir");
        let meta: Arc<dyn MetaStore> = Arc::new(MemStore::new());
        let objects = Arc::new(
            ObjectBlobStore::local(dir.path())
                .expect("open")
                .with_packs(meta.clone()),
        );
        objects
            .put(ObjectId::of_blob(b"x"), Bytes::from_static(b"x"))
            .await
            .expect("put");
        let s = Schedule {
            check: Duration::from_millis(50),
            after_bytes: 1,
            every: Duration::ZERO,
            full_every: Duration::ZERO,
        };
        spawn(meta, objects.clone(), s);
        for _ in 0..100 {
            if objects.last_repack().await.expect("marker").is_some() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("no repack");
    }

    #[tokio::test]
    async fn repacks_when_due_once_and_not_while_another_node_does() {
        let dir = tempfile::tempdir().expect("tempdir");
        let meta: Arc<dyn MetaStore> = Arc::new(MemStore::new());
        let objects = ObjectBlobStore::local(dir.path())
            .expect("open")
            .with_packs(meta.clone());
        let put = |data: &'static [u8]| objects.put(ObjectId::of_blob(data), Bytes::from_static(data));
        put(b"one").await.expect("put");
        // Times in object storage may be whole seconds: write before the second the repack starts
        tokio::time::sleep(Duration::from_millis(1100)).await;
        let s = Schedule {
            check: H,
            after_bytes: 1,
            every: Duration::ZERO,
            full_every: Duration::ZERO,
        };
        assert!(check(&meta, &objects, &s, "me").await.expect("check"), "never repacked");
        assert!(objects.last_repack().await.expect("marker").is_some());
        assert!(!check(&meta, &objects, &s, "me").await.expect("check"), "nothing new");
        // The lease was released: another node may take it, and then this one waits
        tokio::time::sleep(Duration::from_millis(1100)).await;
        put(b"two").await.expect("put");
        meta.acquire_lease(LEASE_SCOPE, "other", 60_000, now_ms())
            .await
            .expect("lease");
        assert!(
            !check(&meta, &objects, &s, "me").await.expect("check"),
            "the other node repacks"
        );
        meta.release_lease(LEASE_SCOPE, "other").await.expect("release");
        assert!(check(&meta, &objects, &s, "me").await.expect("check"));
    }

    const H: Duration = Duration::from_secs(3600);

    #[test]
    fn due_after_a_lot_written_or_a_day_with_anything() {
        let s = Schedule {
            check: H,
            after_bytes: 256 << 20,
            every: 24 * H,
            full_every: Duration::ZERO,
        };
        let now = SystemTime::now();
        assert!(s.enabled());
        assert_eq!(
            s.due(Some(now - H), 300 << 20, now).as_deref(),
            Some("300.0 MiB written since the last repack")
        );
        assert_eq!(s.due(Some(now - H), 100 << 20, now), None);
        assert_eq!(
            s.due(Some(now - 25 * H), 2 << 20, now).as_deref(),
            Some("25.0h since the last repack, 2.0 MiB written")
        );
        assert_eq!(s.due(Some(now - 25 * H), 1000, now), None, "too little to bother");
        assert_eq!(
            s.due(None, 2 << 20, now).as_deref(),
            Some("never repacked, 2.0 MiB written")
        );
        let off = Schedule {
            after_bytes: 0,
            every: Duration::ZERO,
            full_every: Duration::ZERO,
            ..s
        };
        assert!(!off.enabled());
        assert_eq!(off.due(None, u64::MAX, now), None);
        let weekly = Schedule {
            full_every: 7 * 24 * H,
            ..s
        };
        assert!(weekly.full(None, now), "never a full one");
        assert!(!weekly.full(Some(now - 24 * H), now));
        assert!(weekly.full(Some(now - 8 * 24 * H), now));
        assert!(s.full(Some(now), now), "zero: always full");
    }

    #[tokio::test]
    async fn stalled_repack_aborts_and_releases_lease() {
        let meta: Arc<dyn MetaStore> = Arc::new(MemStore::new());
        let lease_ttl = Duration::from_millis(60);
        let ttl_ms = i64::try_from(lease_ttl.as_millis()).expect("ttl");
        let lease = meta
            .acquire_lease(LEASE_SCOPE, "me", ttl_ms, now_ms())
            .await
            .expect("acquire");
        assert_eq!(lease.holder, "me");

        let progress = Arc::new(AtomicU64::new(0));
        let res = tokio::time::timeout(
            Duration::from_millis(500),
            run_leased(
                &meta,
                "me",
                lease_ttl,
                Duration::from_millis(90),
                Duration::from_secs(5),
                progress,
                std::future::pending::<anyhow::Result<()>>(),
            ),
        )
        .await
        .expect("stalled repack kept renewing lease instead of aborting");
        assert!(res.is_err(), "stalled repack must fail");

        let next = meta
            .acquire_lease(LEASE_SCOPE, "other", ttl_ms, now_ms())
            .await
            .expect("other acquire");
        assert_eq!(next.holder, "other", "lease must be released after stall");
    }

    #[tokio::test]
    async fn failed_repack_releases_lease() {
        let meta: Arc<dyn MetaStore> = Arc::new(MemStore::new());
        let lease_ttl = Duration::from_secs(60);
        let ttl_ms = i64::try_from(lease_ttl.as_millis()).expect("ttl");
        meta.acquire_lease(LEASE_SCOPE, "me", ttl_ms, now_ms())
            .await
            .expect("acquire");

        let progress = Arc::new(AtomicU64::new(0));
        let res: anyhow::Result<()> = run_leased(
            &meta,
            "me",
            lease_ttl,
            Duration::from_secs(60),
            Duration::from_secs(300),
            progress,
            async { anyhow::bail!("repack exploded") },
        )
        .await;
        assert!(res.is_err());

        let next = meta
            .acquire_lease(LEASE_SCOPE, "other", ttl_ms, now_ms())
            .await
            .expect("other acquire");
        assert_eq!(next.holder, "other", "lease must be released after error");
    }

    #[tokio::test]
    async fn progressing_repack_renews_lease_and_releases_on_completion() {
        let meta: Arc<dyn MetaStore> = Arc::new(MemStore::new());
        let lease_ttl = Duration::from_millis(90);
        let ttl_ms = i64::try_from(lease_ttl.as_millis()).expect("ttl");
        meta.acquire_lease(LEASE_SCOPE, "me", ttl_ms, now_ms())
            .await
            .expect("acquire");

        let progress = Arc::new(AtomicU64::new(0));
        let p = progress.clone();
        let meta_check = meta.clone();
        let res = run_leased(
            &meta,
            "me",
            lease_ttl,
            Duration::from_millis(120),
            Duration::from_secs(5),
            progress,
            async move {
                for _ in 0..8 {
                    tokio::time::sleep(Duration::from_millis(25)).await;
                    p.fetch_add(1, Ordering::Relaxed);
                }
                // After >200ms (> lease_ttl and > stall_timeout), "me" must still hold the lease
                let probe = meta_check
                    .acquire_lease(LEASE_SCOPE, "other", ttl_ms, now_ms())
                    .await
                    .expect("probe");
                assert_eq!(probe.holder, "me", "active repack must keep renewing lease");
                Ok::<_, anyhow::Error>(42usize)
            },
        )
        .await
        .expect("progressing repack should complete");
        assert_eq!(res, 42);

        let next = meta
            .acquire_lease(LEASE_SCOPE, "other", ttl_ms, now_ms())
            .await
            .expect("other acquire");
        assert_eq!(next.holder, "other", "lease must be released on completion");
    }

    #[tokio::test]
    async fn livelocked_repack_stops_at_max_duration_and_releases_lease() {
        let meta: Arc<dyn MetaStore> = Arc::new(MemStore::new());
        let lease_ttl = Duration::from_millis(60);
        let ttl_ms = i64::try_from(lease_ttl.as_millis()).expect("ttl");
        meta.acquire_lease(LEASE_SCOPE, "me", ttl_ms, now_ms())
            .await
            .expect("acquire");

        let progress = Arc::new(AtomicU64::new(0));
        let p = progress.clone();
        let res = tokio::time::timeout(
            Duration::from_millis(500),
            run_leased(
                &meta,
                "me",
                lease_ttl,
                Duration::from_millis(200),
                Duration::from_millis(120),
                progress,
                async move {
                    loop {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                        p.fetch_add(1, Ordering::Relaxed);
                    }
                    #[allow(unreachable_code)]
                    Ok::<(), anyhow::Error>(())
                },
            ),
        )
        .await
        .expect("livelocked repack did not stop at max_duration");
        assert!(res.is_err());

        let next = meta
            .acquire_lease(LEASE_SCOPE, "other", ttl_ms, now_ms())
            .await
            .expect("other acquire");
        assert_eq!(next.holder, "other", "lease must be released at max_duration");
    }

    #[tokio::test]
    async fn lost_lease_aborts_repack_without_releasing_new_holder() {
        let meta: Arc<dyn MetaStore> = Arc::new(MemStore::new());
        let lease_ttl = Duration::from_millis(60);
        // Another node already holds the lease (simulates expiry + takeover before renewal)
        meta.acquire_lease(LEASE_SCOPE, "other", 60_000, now_ms())
            .await
            .expect("other acquire");

        let progress = Arc::new(AtomicU64::new(0));
        let p = progress.clone();
        let res = tokio::time::timeout(
            Duration::from_millis(500),
            run_leased(
                &meta,
                "me",
                lease_ttl,
                Duration::from_secs(5),
                Duration::from_secs(5),
                progress,
                async move {
                    loop {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                        p.fetch_add(1, Ordering::Relaxed);
                    }
                    #[allow(unreachable_code)]
                    Ok::<(), anyhow::Error>(())
                },
            ),
        )
        .await
        .expect("repack did not abort after losing lease");
        assert!(res.is_err());

        // "other" must still own the lease
        let check = meta
            .acquire_lease(LEASE_SCOPE, "third", 60_000, now_ms())
            .await
            .expect("third acquire");
        assert_eq!(check.holder, "other");
    }

    #[tokio::test]
    async fn panicking_repack_releases_lease() {
        let meta: Arc<dyn MetaStore> = Arc::new(MemStore::new());
        let lease_ttl = Duration::from_secs(60);
        let ttl_ms = i64::try_from(lease_ttl.as_millis()).expect("ttl");
        meta.acquire_lease(LEASE_SCOPE, "me", ttl_ms, now_ms())
            .await
            .expect("acquire");

        let progress = Arc::new(AtomicU64::new(0));
        let res: anyhow::Result<()> = run_leased(
            &meta,
            "me",
            lease_ttl,
            Duration::from_secs(60),
            Duration::from_secs(300),
            progress,
            async { panic!("unexpected panic during repack") },
        )
        .await;
        assert!(res.is_err());

        let next = meta
            .acquire_lease(LEASE_SCOPE, "other", ttl_ms, now_ms())
            .await
            .expect("other acquire");
        assert_eq!(next.holder, "other", "lease must be released after panic");
    }

    #[tokio::test]
    async fn repeated_autorepack_failures_are_bounded_and_do_not_loop_forever() {
        use std::sync::atomic::AtomicUsize;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let attempts = Arc::new(AtomicUsize::new(0));
        let server_attempts = attempts.clone();
        let server = tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                server_attempts.fetch_add(1, Ordering::SeqCst);
                tokio::spawn(async move {
                    let mut buf = [0u8; 1024];
                    let _ = sock.read(&mut buf).await;
                    let _ = sock
                        .write_all(
                            b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        )
                        .await;
                });
            }
        });

        let meta: Arc<dyn MetaStore> = Arc::new(MemStore::new());
        let cfg = scion_store_blob::S3Config {
            endpoint: Some(format!("http://{addr}")),
            bucket: "b".into(),
            region: "us-east-1".into(),
            access_key_id: "k".into(),
            secret_access_key: "s".into(),
            provider: scion_store_blob::S3Provider::Generic,
            virtual_hosted_style: Some(false),
            max_retries: Some(0),
            ..Default::default()
        };
        let objects = Arc::new(ObjectBlobStore::s3(&cfg).expect("s3").with_packs(meta.clone()));
        let s = Schedule {
            check: Duration::from_millis(5),
            after_bytes: 1,
            every: Duration::ZERO,
            full_every: Duration::ZERO,
        };
        spawn(meta, objects, s);
        tokio::time::timeout(Duration::from_secs(30), async {
            while attempts.load(Ordering::SeqCst) < 5 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("5 attempts");
        // A loop that does not stop tries again after 5ms * 32 = 160ms.
        tokio::time::sleep(Duration::from_secs(1)).await;
        server.abort();
        assert_eq!(
            attempts.load(Ordering::SeqCst),
            5,
            "autorepack must stop after bounded retries instead of looping forever"
        );
    }

    #[test]
    fn failure_backoff_doubles_and_caps() {
        let base = Duration::from_secs(15 * 60);
        let max = Duration::from_secs(4 * 3600);
        assert_eq!(failure_backoff(base, 1, max), Duration::from_secs(30 * 60));
        assert_eq!(failure_backoff(base, 2, max), Duration::from_secs(60 * 60));
        assert_eq!(failure_backoff(base, 3, max), Duration::from_secs(120 * 60));
        assert_eq!(failure_backoff(base, 4, max), max);
        assert_eq!(failure_backoff(base, 32, max), max);
        // If base exceeds max, never shrink below base.
        assert_eq!(
            failure_backoff(Duration::from_secs(6 * 3600), 1, max),
            Duration::from_secs(6 * 3600)
        );
    }

    #[tokio::test]
    async fn transient_failures_reset_retry_budget_after_success() {
        let mut calls = 0usize;
        // Fails twice, succeeds once (resetting consecutive failures), then fails 3 times and stops.
        let outcomes = [false, false, true, false, false, false];
        tokio::time::timeout(
            Duration::from_secs(2),
            run_loop(Duration::from_millis(2), 3, Duration::from_millis(20), || {
                let idx = calls;
                calls += 1;
                let ok = outcomes.get(idx).copied().unwrap_or(false);
                async move {
                    if ok {
                        Ok(true)
                    } else {
                        anyhow::bail!("transient failure #{idx}")
                    }
                }
            }),
        )
        .await
        .expect("run_loop must exit after hitting max_consecutive_failures");
        assert_eq!(
            calls, 6,
            "2 failures + 1 success (reset) + 3 consecutive failures = 6 total attempts"
        );
    }
}
