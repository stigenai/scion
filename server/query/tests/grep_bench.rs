//! `scn grep` benchmark on a monorepo-sized tree, over the store stack the server uses
//! (`RedactedBlobs` on packed `ObjectBlobStore`, PostgreSQL metadata). Not run by default:
//!
//!   SCION_BENCH_PG_URL=postgres://... cargo test --release -p scion-query --test grep_bench -- --ignored --nocapture
//!
//! SCION_BENCH_FILES (19033), SCION_BENCH_FILE_BYTES (mean, 8192), SCION_BENCH_SAMPLES (20),
//! SCION_BENCH_BLOB_DIR (a temporary directory). Without SCION_BENCH_PG_URL the metadata is in memory.

use std::sync::Arc;
use std::time::Instant;

use bytes::Bytes;
use scion_object::{EntryMode, ObjectId, ObjectKind, Tree, TreeEntry};
use scion_query::{GrepOptions, GrepStart, grep};
use scion_store::{BlobStore, MemStore, MetaStore, RedactedBlobs};
use scion_store_blob::ObjectBlobStore;

const PROJECTS: usize = 20;
/// Files per directory, and directories per package.
const PER_DIR: usize = 8;

fn env(name: &str, default: usize) -> usize {
    std::env::var(name).ok().and_then(|v| v.parse().ok()).unwrap_or(default)
}

/// Deterministic pseudo-random numbers (xorshift).
struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
}

/// Source-like text of about `bytes` bytes.
fn content(rng: &mut Rng, file: usize, bytes: u64) -> String {
    const WORDS: [&str; 16] = [
        "return", "err", "ctx", "if", "func", "string", "nil", "for", "range", "value", "config", "client", "request",
        "handler", "type", "struct",
    ];
    let len = bytes / 2 + rng.below(bytes.max(1));
    let mut s = format!("// file {file}\n");
    if file.is_multiple_of(128) {
        s.push_str("func main() {\n");
    }
    if file == 7 {
        s.push_str("const SCION_REPACK_AFTER = 1\n");
    }
    while (s.len() as u64) < len {
        for _ in 0..3 + rng.below(8) {
            s.push_str(WORDS[rng.below(16) as usize]);
            s.push(' ');
        }
        s.push_str(&format!("x{}\n", rng.below(100_000)));
    }
    s
}

struct Repo {
    objects: Vec<(ObjectId, Bytes)>,
    blobs: Vec<ObjectId>,
    root: ObjectId,
    project: ObjectId,
    bytes: u64,
}

fn tree(objects: &mut Vec<(ObjectId, Bytes)>, entries: Vec<TreeEntry>) -> ObjectId {
    let bytes = Tree::new(entries).expect("tree").encode();
    let id = ObjectId::hash(ObjectKind::Tree, &bytes);
    objects.push((id, bytes.into()));
    id
}

fn dir(name: String, id: ObjectId) -> TreeEntry {
    TreeEntry {
        name,
        mode: EntryMode::Tree,
        id,
        size: 0,
    }
}

/// `projects/pkgNN/dirNN/fileNNNNN.go`, also written under `work` for `git grep`.
fn build(files: usize, mean: u64, work: &std::path::Path) -> Repo {
    let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
    let (mut objects, mut blobs, mut bytes) = (Vec::new(), Vec::new(), 0);
    let mut roots = Vec::new();
    let mut n = 0;
    for p in 0..PROJECTS {
        let count = files / PROJECTS + usize::from(p < files % PROJECTS);
        let mut pkgs: Vec<Vec<TreeEntry>> = Vec::new();
        for (d, start) in (0..count).step_by(PER_DIR).enumerate() {
            let rel = format!("project{p:02}/pkg{:02}/dir{:02}", d / PER_DIR, d % PER_DIR);
            std::fs::create_dir_all(work.join(&rel)).expect("mkdir");
            let mut entries = Vec::new();
            for _ in start..(start + PER_DIR).min(count) {
                let name = format!("file{n:05}.go");
                let text = content(&mut rng, n, mean);
                std::fs::write(work.join(&rel).join(&name), &text).expect("write");
                let id = ObjectId::of_blob(text.as_bytes());
                bytes += text.len() as u64;
                entries.push(TreeEntry {
                    name,
                    mode: EntryMode::File,
                    id,
                    size: text.len() as u64,
                });
                blobs.push(id);
                objects.push((id, Bytes::from(text)));
                n += 1;
            }
            let id = tree(&mut objects, entries);
            if d % PER_DIR == 0 {
                pkgs.push(Vec::new());
            }
            pkgs.last_mut()
                .expect("pkg")
                .push(dir(format!("dir{:02}", d % PER_DIR), id));
        }
        let pkgs = pkgs
            .into_iter()
            .enumerate()
            .map(|(i, dirs)| dir(format!("pkg{i:02}"), tree(&mut objects, dirs)))
            .collect();
        roots.push(dir(format!("project{p:02}"), tree(&mut objects, pkgs)));
    }
    let project = roots[0].id;
    let root = tree(&mut objects, roots);
    Repo {
        objects,
        blobs,
        root,
        project,
        bytes,
    }
}

/// CPU seconds of this process so far (Linux; 0 elsewhere).
fn cpu_seconds() -> f64 {
    let stat = std::fs::read_to_string("/proc/self/stat").unwrap_or_default();
    let ticks: u64 = stat
        .rsplit(')')
        .next()
        .unwrap_or_default()
        .split_whitespace()
        .skip(11)
        .take(2)
        .filter_map(|v| v.parse::<u64>().ok())
        .sum();
    ticks as f64 / 100.0
}

fn memory(field: &str) -> String {
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    status
        .lines()
        .find(|l| l.starts_with(field))
        .map_or_else(|| "?".into(), |l| l[field.len() + 1..].trim().to_owned())
}

async fn sample<F: AsyncFnMut() -> u64>(name: &str, samples: usize, mut run: F) {
    let mut ms = Vec::with_capacity(samples);
    let cpu = cpu_seconds();
    let mut found = 0;
    for _ in 0..samples {
        let t = Instant::now();
        found = run().await;
        ms.push(t.elapsed().as_secs_f64() * 1000.0);
    }
    let cpu = (cpu_seconds() - cpu) * 1000.0 / samples as f64;
    ms.sort_by(f64::total_cmp);
    let pct = |p: f64| ms[((ms.len() as f64 * p) as usize).min(ms.len() - 1)];
    println!(
        "{name:<34} n={samples:<3} p50={:>8.1}ms p90={:>8.1}ms p99={:>8.1}ms cpu={cpu:>7.1}ms found={found}",
        pct(0.5),
        pct(0.9),
        pct(0.99)
    );
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "benchmark; run manually with --release"]
async fn grep_on_monorepo() {
    let files = env("SCION_BENCH_FILES", 19_033);
    let mean = env("SCION_BENCH_FILE_BYTES", 8192) as u64;
    let samples = env("SCION_BENCH_SAMPLES", 20);
    let tmp = tempfile::tempdir().expect("tempdir");
    let work = tmp.path().join("work");
    let blob_dir = std::env::var("SCION_BENCH_BLOB_DIR").map_or_else(|_| tmp.path().join("blobs"), Into::into);
    let repo = build(files, mean, &work);

    let meta: Arc<dyn MetaStore> = match std::env::var("SCION_BENCH_PG_URL") {
        Ok(url) => scion_store_sql::connect(&url).await.expect("postgres"),
        Err(_) => Arc::new(MemStore::new()),
    };
    // Use a new database for each run: a second run on the same database fails with MissingObject.
    let name = format!("grep-bench-{}", std::process::id());
    meta.create_repo(&name).await.expect("repo");
    let open = || {
        Arc::new(
            ObjectBlobStore::local(&blob_dir)
                .expect("blob dir")
                .with_packs(meta.clone()),
        )
    };
    open().put_many(&repo.objects).await.expect("put");
    let mem = MemStore::new();
    for (id, b) in &repo.objects {
        mem.put(*id, b.clone()).await.expect("put");
    }
    println!(
        "{files} files, {} objects, {:.1} MiB of file contents; VmRSS before {}",
        repo.objects.len(),
        repo.bytes as f64 / 1048576.0,
        memory("VmRSS")
    );

    let start = |path: &str, id| GrepStart {
        path: path.into(),
        mode: EntryMode::Tree,
        id,
        size: 0,
    };
    let all = [start("", repo.root)];
    let one = [start("project00", repo.project)];
    let opts = |p: &str, max_file_size| GrepOptions::new(p, true, false, 1000, max_file_size).expect("pattern");
    let rare = opts("SCION_REPACK_AFTER", 1 << 20);
    let common = opts("func main()", 1 << 20);
    // Skips every file, so only the trees are read.
    let walk = opts("SCION_REPACK_AFTER", 0);

    let warm = open();
    let redacted = RedactedBlobs::new(warm.clone(), meta.clone(), &name);
    let run = async |blobs: &dyn BlobStore, starts: &[GrepStart], o: &GrepOptions| {
        grep(blobs, starts, o).await.expect("grep").matches.len() as u64
    };
    // A fresh store has no cached pack locations or bytes: the first query after a restart.
    sample("cold: whole repo, 1 match", samples.min(5), async || {
        let cold = RedactedBlobs::new(open(), meta.clone(), &name);
        run(&cold, &all, &rare).await
    })
    .await;
    run(&redacted, &all, &rare).await;
    sample("warm: whole repo, 1 match", samples, async || {
        run(&redacted, &all, &rare).await
    })
    .await;
    sample("warm: whole repo, common pattern", samples, async || {
        run(&redacted, &all, &common).await
    })
    .await;
    sample("warm: one project", samples, async || {
        run(&redacted, &one, &common).await
    })
    .await;
    println!("-- where the time goes (whole repo, 1 match, warm) --");
    sample("tree walk only", samples, async || run(&redacted, &all, &walk).await).await;
    sample("no redaction check", samples, async || {
        run(warm.as_ref(), &all, &rare).await
    })
    .await;
    sample("in memory (match cost)", samples, async || run(&mem, &all, &rare).await).await;
    sample("batched: blobs by get_many(1000)", samples, async || {
        let mut n = 0;
        for chunk in repo.blobs.chunks(1000) {
            n += redacted.get_many(chunk).await.expect("get_many").len() as u64;
        }
        n
    })
    .await;
    sample("per blob: get_redactions", samples.min(5), async || {
        for id in &repo.blobs {
            meta.get_redactions(&name, std::slice::from_ref(id))
                .await
                .expect("redactions");
        }
        repo.blobs.len() as u64
    })
    .await;

    let git = |args: &[&str]| {
        let out = std::process::Command::new("git")
            .arg("-C")
            .arg(&work)
            .args(args)
            .output()
            .expect("git");
        assert!(out.status.success(), "git {args:?}");
        out.stdout.iter().filter(|b| **b == b'\n').count() as u64
    };
    git(&["init", "-q"]);
    git(&["add", "-A"]);
    sample("git grep: whole repo, 1 match", samples, async || {
        git(&["grep", "-n", "-F", "SCION_REPACK_AFTER"])
    })
    .await;
    sample("git grep: one project", samples, async || {
        git(&["grep", "-n", "-F", "func main()", "--", "project00"])
    })
    .await;
    println!("VmRSS {}, peak (VmHWM) {}", memory("VmRSS"), memory("VmHWM"));
}
