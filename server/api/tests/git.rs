//! The git gateway with the real git CLI: clone, fetch and pull over smart HTTP (protocol v0 and
//! v2), SHAs equal to GetGitShas, and the errors for what it does not serve. Skipped without git.

use std::path::Path;
use std::process::{Command, Output};
use std::sync::Arc;

use scion_api::scion_auth::{AuthConfig, Guard, GuardConfig};
use scion_api::{App, ServerConfig, serve};
use scion_client::{Auth, Client, EntryMode};
use scion_store::{MemStore, MetaStore};
use tokio::net::TcpListener;

fn have_git() -> bool {
    Command::new("git")
        .arg("--version")
        .output()
        .is_ok_and(|o| o.status.success())
}

/// Runs git with no user or system configuration and no proxy.
async fn git(dir: &Path, args: &[&str]) -> Output {
    let dir = dir.to_path_buf();
    let args: Vec<String> = args.iter().map(|s| (*s).to_string()).collect();
    tokio::task::spawn_blocking(move || {
        Command::new("git")
            .args(&args)
            .current_dir(&dir)
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap_or_default())
            .env("HOME", &dir)
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_TERMINAL_PROMPT", "0")
            .env("no_proxy", "*")
            .env("LC_ALL", "C")
            // No background gc or maintenance rewriting packs while a test reads them
            .env("GIT_CONFIG_COUNT", "2")
            .env("GIT_CONFIG_KEY_0", "gc.auto")
            .env("GIT_CONFIG_VALUE_0", "0")
            .env("GIT_CONFIG_KEY_1", "maintenance.auto")
            .env("GIT_CONFIG_VALUE_1", "false")
            .output()
            .expect("run git")
    })
    .await
    .expect("join")
}

async fn ok(dir: &Path, args: &[&str]) -> String {
    let o = git(dir, args).await;
    assert!(
        o.status.success(),
        "git {args:?} failed: {}",
        String::from_utf8_lossy(&o.stderr)
    );
    String::from_utf8_lossy(&o.stdout).into_owned()
}

async fn fails(dir: &Path, args: &[&str]) -> String {
    let o = git(dir, args).await;
    assert!(!o.status.success(), "git {args:?} succeeded");
    String::from_utf8_lossy(&o.stderr).into_owned()
}

async fn start(mut config: ServerConfig, store: Arc<MemStore>) -> (String, tokio::sync::oneshot::Sender<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let url = format!("http://{}", listener.local_addr().expect("addr"));
    if let Some(cluster) = &mut config.cluster {
        cluster.node = url.clone();
    }
    let app = App {
        config: Arc::new(ServerConfig {
            warm_record_cache: false,
            ..config
        }),
        meta: store.clone(),
        blobs: store,
    };
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    tokio::spawn(serve(listener, app, async {
        let _ = rx.await;
    }));
    (url, tx)
}

#[tokio::test(flavor = "multi_thread")]
async fn git_clones_fetches_and_pulls() {
    if !have_git() {
        eprintln!("git not installed; skipping");
        return;
    }
    let store = Arc::new(MemStore::new());
    store.create_repo("mono").await.expect("repo");
    let (url, _stop) = start(ServerConfig::default(), store.clone()).await;
    let c = Client::builder()
        .endpoint(&url)
        .repo("mono")
        .build()
        .await
        .expect("connect");
    let a = c
        .changeset(None)
        .put("README.md", "hello\n")
        .put("src/lib.rs", "pub fn f() {}\n")
        .put_with_mode("run.sh", EntryMode::Executable, "#!/bin/sh\necho hi\n")
        .put_with_mode("link", EntryMode::Symlink, "README.md")
        .message("first\n")
        .create()
        .await
        .expect("commit");
    c.land("main", &a.id).await.expect("land");
    let b = c
        .changeset(Some(a.id))
        .put("src/lib.rs", "pub fn f() -> u8 { 1 }\n")
        .put("docs/guide.md", "# Guide\n")
        .message("second\n")
        .create()
        .await
        .expect("commit");
    c.land("main", &b.id).await.expect("land");
    c.create_ref("feature", &a.id).await.expect("branch");
    c.create_ref("tags/v1", &b.id).await.expect("tag");

    let tmp = tempfile::tempdir().expect("tmp");
    let root = tmp.path();
    let shas = c.git_shas(&[a.id, b.id]).await.expect("shas");

    // ls-remote lists HEAD, branches and tags with the SHAs GetGitShas gives
    let refs = ok(root, &["ls-remote", &format!("{url}/mono")]).await;
    assert!(refs.contains(&format!("{}\tHEAD", shas[1])), "{refs}");
    assert!(refs.contains(&format!("{}\trefs/heads/main", shas[1])), "{refs}");
    assert!(refs.contains(&format!("{}\trefs/heads/feature", shas[0])), "{refs}");
    assert!(refs.contains(&format!("{}\trefs/tags/v1", shas[1])), "{refs}");

    // Protocol v2 (git's default) and v0, with and without .git
    for (dir, version, path) in [("v2", "2", "mono"), ("v0", "0", "mono.git")] {
        ok(
            root,
            &[
                "-c",
                &format!("protocol.version={version}"),
                "clone",
                "-q",
                &format!("{url}/{path}"),
                dir,
            ],
        )
        .await;
        let w = root.join(dir);
        assert_eq!(
            std::fs::read_to_string(w.join("src/lib.rs")).expect("read"),
            "pub fn f() -> u8 { 1 }\n"
        );
        let log = ok(&w, &["log", "--format=%H %s"]).await;
        assert_eq!(log, format!("{} second\n{} first\n", shas[1], shas[0]));
        ok(&w, &["fsck", "--strict", "--no-dangling"]).await;
        let files = ok(&w, &["ls-files", "-s"]).await;
        assert!(files.contains("100755 ") && files.contains("\trun.sh"), "{files}");
        assert!(files.contains("120000 ") && files.contains("\tlink"), "{files}");
        let head = ok(&w, &["rev-parse", "--abbrev-ref", "HEAD"]).await;
        assert_eq!(head.trim(), "main");
    }

    // A new commit lands: fetch sends only what is new, pull fast-forwards
    let d = c
        .changeset(Some(b.id))
        .put("README.md", "hello again\n")
        .delete("docs/guide.md")
        .message("third\n")
        .create()
        .await
        .expect("commit");
    c.land("main", &d.id).await.expect("land");
    let w = root.join("v2");
    let fetched = git(&w, &["fetch", "-v", "origin"]).await;
    assert!(fetched.status.success(), "{}", String::from_utf8_lossy(&fetched.stderr));
    ok(&w, &["pull", "-q", "--ff-only"]).await;
    assert_eq!(
        std::fs::read_to_string(w.join("README.md")).expect("read"),
        "hello again\n"
    );
    assert!(!w.join("docs/guide.md").exists());
    let sha = c.git_shas(&[d.id]).await.expect("sha").remove(0);
    assert_eq!(ok(&w, &["rev-parse", "HEAD"]).await.trim(), sha);
    ok(&w, &["fsck", "--strict", "--no-dangling"]).await;
    // The same over v0
    let w0 = root.join("v0");
    ok(&w0, &["-c", "protocol.version=0", "pull", "-q", "--ff-only"]).await;
    assert_eq!(ok(&w0, &["rev-parse", "HEAD"]).await.trim(), sha);

    // Up to date: nothing to fetch
    ok(&w, &["fetch", "-q", "origin"]).await;

    // Shallow clones: the newest commit only, then a pull, then deeper and the whole history
    for (dir, version) in [("s2", "2"), ("s0", "0")] {
        let v = format!("protocol.version={version}");
        ok(
            root,
            &["-c", &v, "clone", "-q", "--depth", "1", &format!("{url}/mono"), dir],
        )
        .await;
        let s = root.join(dir);
        assert_eq!(ok(&s, &["rev-list", "--count", "HEAD"]).await.trim(), "1");
        assert_eq!(
            std::fs::read_to_string(s.join(".git/shallow")).expect("shallow").trim(),
            sha
        );
        assert_eq!(
            std::fs::read_to_string(s.join("README.md")).expect("read"),
            "hello again\n"
        );
        ok(&s, &["fsck", "--no-dangling"]).await;
        ok(&s, &["-c", &v, "fetch", "-q", "--depth", "2", "origin"]).await;
        assert_eq!(ok(&s, &["rev-list", "--count", "origin/main"]).await.trim(), "2");
        ok(&s, &["-c", &v, "fetch", "-q", "--unshallow", "origin"]).await;
        assert_eq!(ok(&s, &["rev-list", "--count", "origin/main"]).await.trim(), "3");
        assert!(!s.join(".git/shallow").exists());
        ok(&s, &["fsck", "--strict", "--no-dangling"]).await;
    }
    // By date: the commits from 2000-01-01 on, which here is all of them
    ok(
        root,
        &[
            "clone",
            "-q",
            "--shallow-since=2000-01-01",
            &format!("{url}/mono"),
            "since",
        ],
    )
    .await;
    assert_eq!(
        ok(&root.join("since"), &["rev-list", "--count", "HEAD"]).await.trim(),
        "3"
    );
    // A date after every commit: the tip alone, its parents cut
    ok(
        root,
        &[
            "clone",
            "-q",
            "--shallow-since=2090-01-01",
            &format!("{url}/mono"),
            "late",
        ],
    )
    .await;
    assert_eq!(
        ok(&root.join("late"), &["rev-list", "--count", "HEAD"]).await.trim(),
        "1"
    );
    let e = fails(
        root,
        &[
            "clone",
            "-q",
            "--shallow-exclude=feature",
            &format!("{url}/mono"),
            "excl",
        ],
    )
    .await;
    assert!(e.contains("--shallow-exclude is not supported"), "{e}");
    let missing = fails(root, &["clone", "-q", &format!("{url}/nope"), "nope"]).await;
    assert!(missing.contains("not found"), "{missing}");
}

#[tokio::test(flavor = "multi_thread")]
async fn git_needs_a_token_where_scn_does() {
    if !have_git() {
        eprintln!("git not installed; skipping");
        return;
    }
    let store = Arc::new(MemStore::new());
    store.create_repo("mono").await.expect("repo");
    let auth = GuardConfig {
        required: true,
        auth: AuthConfig::parse("[token]\nissuer = \"https://scion.test\"\n").expect("auth"),
        signing_key_pem: Some(scion_api::scion_auth::token::generate_signing_key()),
    };
    let guard = Guard::build(auth.clone(), store.clone(), Arc::new(|_: &str| None)).expect("guard");
    guard
        .set_policy(
            "[[rule]]\nsubjects = [\"user:ada\"]\nrepos = [\"mono\"]\nactions = [\"land\"]\n\
             [[rule]]\nsubjects = [\"user:rita\"]\nrepos = [\"mono\"]\nactions = [\"read\"]\n\
             [[rule]]\nsubjects = [\"user:wes\"]\nrepos = [\"mono\"]\nactions = [\"write\"]\n",
        )
        .await
        .expect("policy");
    let token = |who: &'static str| {
        let g = guard.clone();
        async move { g.create_token("pat", who, vec![], "test", None).await.expect("token").0 }
    };
    let (ada, bob) = (token("ada").await, token("bob").await);
    let (rita, wes) = (token("rita").await, token("wes").await);
    let (url, _stop) = start(
        ServerConfig {
            auth,
            ..ServerConfig::default()
        },
        store.clone(),
    )
    .await;
    let c = Client::builder()
        .endpoint(&url)
        .repo("mono")
        .auth(Auth::Bearer(ada.clone()))
        .build()
        .await
        .expect("connect");
    let a = c
        .changeset(None)
        .put("a.txt", "a\n")
        .message("a\n")
        .create()
        .await
        .expect("commit");
    c.land("main", &a.id).await.expect("land");

    let tmp = tempfile::tempdir().expect("tmp");
    let root = tmp.path();
    let host = url.trim_start_matches("http://");
    // No credentials: git asks for them, and cannot here
    let e = fails(root, &["clone", "-q", &format!("{url}/mono"), "anon"]).await;
    assert!(
        e.contains("could not read Username") || e.contains("Authentication failed"),
        "{e}"
    );
    // A token that cannot read the repository, and a bad one
    let e = fails(root, &["clone", "-q", &format!("http://git:{bob}@{host}/mono"), "bob"]).await;
    assert!(e.contains("403") || e.contains("permission denied"), "{e}");
    let e = fails(
        root,
        &["clone", "-q", &format!("http://git:scn_pat_bad@{host}/mono"), "bad"],
    )
    .await;
    assert!(e.contains("Authentication failed") || e.contains("401"), "{e}");
    // The token as the password of any user name
    ok(root, &["clone", "-q", &format!("http://git:{ada}@{host}/mono"), "ada"]).await;
    assert_eq!(std::fs::read_to_string(root.join("ada/a.txt")).expect("read"), "a\n");

    // Pushing needs write, and moving a branch needs land
    let w = root.join("ada");
    std::fs::write(w.join("b.txt"), "b\n").expect("write");
    commit_all(&w, "b").await;
    let e = fails(&w, &["push", "-q", &format!("http://git:{rita}@{host}/mono"), "main"]).await;
    assert!(e.contains("403") || e.contains("permission denied"), "{e}");
    let e = fails(&w, &["push", "-q", &format!("http://git:{wes}@{host}/mono"), "main"]).await;
    assert!(e.contains("permission denied"), "{e}");
    ok(&w, &["push", "-q", "origin", "main"]).await;
    let sha = c.git_sha("main").await.expect("sha");
    assert_eq!(sha, Some(ok(&w, &["rev-parse", "HEAD"]).await.trim().to_string()));
}

#[tokio::test(flavor = "multi_thread")]
async fn no_git_leaves_git_requests_unanswered() {
    if !have_git() {
        eprintln!("git not installed; skipping");
        return;
    }
    let store = Arc::new(MemStore::new());
    store.create_repo("mono").await.expect("repo");
    let (url, _stop) = start(
        ServerConfig {
            git: false,
            ..ServerConfig::default()
        },
        store,
    )
    .await;
    let tmp = tempfile::tempdir().expect("tmp");
    fails(tmp.path(), &["ls-remote", &format!("{url}/mono")]).await;
    // gRPC still works
    let c = Client::builder()
        .endpoint(&url)
        .repo("mono")
        .build()
        .await
        .expect("connect");
    let a = c.changeset(None).put("a", "a").message("a").create().await;
    assert!(a.is_ok(), "{a:?}");
}

/// Commits imported from git keep their SHAs through the gateway: the clone has exactly the
/// source repository's objects, merges included.
#[tokio::test(flavor = "multi_thread")]
async fn imported_history_comes_back_object_for_object() {
    if !have_git() {
        eprintln!("git not installed; skipping");
        return;
    }
    let tmp = tempfile::tempdir().expect("tmp");
    let root = tmp.path();
    let src = root.join("src");
    std::fs::create_dir(&src).expect("mkdir");
    let commit = |msg: &'static str, date: &'static str| {
        let src = src.clone();
        async move {
            ok(&src, &["add", "-A"]).await;
            let o = git(
                &src,
                &[
                    "-c",
                    "user.name=Ada",
                    "-c",
                    "user.email=ada@x",
                    "commit",
                    "-qm",
                    msg,
                    &format!("--date={date}"),
                ],
            )
            .await;
            assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
        }
    };
    ok(&src, &["init", "-q", "-b", "main"]).await;
    std::fs::create_dir_all(src.join("a/b")).expect("mkdir");
    std::fs::write(src.join("a/b/c.txt"), "c\n").expect("write");
    std::fs::write(src.join("top.txt"), "top\n").expect("write");
    commit("one", "2020-01-01T00:00:00+0800").await;
    ok(&src, &["checkout", "-qb", "side"]).await;
    std::fs::write(src.join("a/side.txt"), "side\n").expect("write");
    commit("side", "2020-01-02T00:00:00+0800").await;
    ok(&src, &["checkout", "-q", "main"]).await;
    std::fs::write(src.join("top.txt"), "top 2\n").expect("write");
    commit("two", "2020-01-03T00:00:00-0130").await;
    let o = git(
        &src,
        &[
            "-c",
            "user.name=Ada",
            "-c",
            "user.email=ada@x",
            "merge",
            "-q",
            "--no-edit",
            "side",
        ],
    )
    .await;
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
    // A commit in another encoding, then a signed one (written by hand: no gpg needed)
    std::fs::write(src.join("top.txt"), "top 3\n").expect("write");
    ok(&src, &["add", "-A"]).await;
    ok(
        &src,
        &[
            "-c",
            "user.name=Ada",
            "-c",
            "user.email=ada@x",
            "-c",
            "i18n.commitEncoding=ISO-8859-1",
            "commit",
            "-qm",
            "latin",
        ],
    )
    .await;
    let head = ok(&src, &["cat-file", "commit", "HEAD"]).await;
    let parent = ok(&src, &["rev-parse", "HEAD"]).await;
    let (headers, _) = head.split_once("\n\n").expect("commit");
    let tree = headers.lines().next().expect("tree line");
    let signed = format!(
        "{tree}\nparent {}\nauthor Ada <ada@x> 1600000000 +0000\ncommitter Ada <ada@x> 1600000000 +0000\n\
         gpgsig -----BEGIN PGP SIGNATURE-----\n \n abc\n -----END PGP SIGNATURE-----\n\nsigned\n",
        parent.trim()
    );
    std::fs::write(root.join("signed.txt"), signed).expect("write");
    let sha = ok(
        &src,
        &[
            "hash-object",
            "-t",
            "commit",
            "-w",
            root.join("signed.txt").to_str().expect("path"),
        ],
    )
    .await;
    ok(&src, &["update-ref", "refs/heads/main", sha.trim()]).await;

    let store = Arc::new(MemStore::new());
    store.create_repo("imported").await.expect("repo");
    let (url, _stop) = start(ServerConfig::default(), store).await;
    let c = Client::builder()
        .endpoint(&url)
        .repo("imported")
        .build()
        .await
        .expect("connect");
    scion_gitimport::import(&c, &src, "main", "main", |_, _| {})
        .await
        .expect("import");

    ok(root, &["clone", "-q", "--mirror", &format!("{url}/imported"), "copy"]).await;
    let objects =
        |dir: std::path::PathBuf| async move { ok(&dir, &["cat-file", "--batch-all-objects", "--batch-check"]).await };
    assert_eq!(objects(root.join("copy")).await, objects(src.join(".git")).await);
    assert_eq!(
        ok(&root.join("copy"), &["rev-parse", "main"]).await,
        ok(&src, &["rev-parse", "main"]).await
    );
}

/// A clone with unrelated history sends haves the server does not know, round after round.
#[tokio::test(flavor = "multi_thread")]
async fn fetching_into_unrelated_history_negotiates_then_sends_everything() {
    if !have_git() {
        eprintln!("git not installed; skipping");
        return;
    }
    let store = Arc::new(MemStore::new());
    store.create_repo("mono").await.expect("repo");
    let (url, _stop) = start(ServerConfig::default(), store).await;
    let c = Client::builder()
        .endpoint(&url)
        .repo("mono")
        .build()
        .await
        .expect("connect");
    let a = c
        .changeset(None)
        .put("a.txt", "a\n")
        .message("a\n")
        .create()
        .await
        .expect("commit");
    c.land("main", &a.id).await.expect("land");

    let tmp = tempfile::tempdir().expect("tmp");
    let w = tmp.path().join("w");
    std::fs::create_dir(&w).expect("mkdir");
    ok(&w, &["init", "-q", "-b", "local"]).await;
    for i in 0..40 {
        ok(
            &w,
            &[
                "-c",
                "user.name=T",
                "-c",
                "user.email=t@x",
                "commit",
                "-q",
                "--allow-empty",
                "-m",
                &format!("{i}"),
            ],
        )
        .await;
    }
    for version in ["2", "0"] {
        ok(
            &w,
            &[
                "-c",
                &format!("protocol.version={version}"),
                "fetch",
                "-q",
                &format!("{url}/mono"),
                &format!("main:v{version}"),
            ],
        )
        .await;
        assert_eq!(ok(&w, &["show", &format!("v{version}:a.txt")]).await, "a\n");
    }
}

/// git commit with fixed identities.
async fn commit_all(dir: &Path, msg: &str) {
    ok(dir, &["add", "-A"]).await;
    ok(
        dir,
        &[
            "-c",
            "user.name=Grace",
            "-c",
            "user.email=grace@x",
            "commit",
            "-qm",
            msg,
        ],
    )
    .await;
}

/// Pushes from git land as Scion commits that keep their SHAs: files, executables, symlinks,
/// renames, file/directory swaps, merges, signed commits, branches and tags; non-fast-forwards
/// are refused, forced pushes and deletes work, and annotated tags keep their tag objects.
#[tokio::test(flavor = "multi_thread")]
async fn git_pushes_land_as_scion_commits() {
    if !have_git() {
        eprintln!("git not installed; skipping");
        return;
    }
    let store = Arc::new(MemStore::new());
    store.create_repo("mono").await.expect("repo");
    let (url, _stop) = start(ServerConfig::default(), store.clone()).await;
    let c = Client::builder()
        .endpoint(&url)
        .repo("mono")
        .build()
        .await
        .expect("connect");
    let a = c
        .changeset(None)
        .put("README.md", "hello\n")
        .put("lib/a.rs", "a\n")
        .put("lib/b.rs", "b\n")
        .put("x", "x is a file\n")
        .message("base\n")
        .create()
        .await
        .expect("commit");
    c.land("main", &a.id).await.expect("land");

    let tmp = tempfile::tempdir().expect("tmp");
    let root = tmp.path();
    ok(root, &["clone", "-q", &format!("{url}/mono"), "w"]).await;
    let w = root.join("w");
    // Edits, a new directory, an executable, a symlink, a rename, a deletion, file <-> directory
    std::fs::write(w.join("README.md"), "hello from git\n").expect("write");
    std::fs::create_dir_all(w.join("docs/deep")).expect("mkdir");
    std::fs::write(w.join("docs/deep/guide.md"), "# Guide\n").expect("write");
    std::fs::write(w.join("run.sh"), "#!/bin/sh\n").expect("write");
    ok(&w, &["update-index", "--add", "--chmod=+x", "run.sh"]).await;
    std::os::unix::fs::symlink("README.md", w.join("link")).expect("symlink");
    ok(&w, &["mv", "lib/b.rs", "lib/c.rs"]).await;
    std::fs::remove_file(w.join("lib/a.rs")).expect("rm");
    std::fs::remove_file(w.join("x")).expect("rm");
    std::fs::create_dir(w.join("x")).expect("mkdir");
    std::fs::write(w.join("x/inside.txt"), "x is a directory now\n").expect("write");
    commit_all(&w, "many changes").await;
    // Renaming a whole directory: git sends no tree or blob for it
    ok(&w, &["mv", "docs", "manual"]).await;
    commit_all(&w, "rename docs").await;
    ok(&w, &["push", "-q", "origin", "main"]).await;
    let head = ok(&w, &["rev-parse", "HEAD"]).await;
    assert_eq!(c.git_sha("main").await.expect("sha").as_deref(), Some(head.trim()));
    let read = |path: &'static str| {
        let c = c.clone();
        async move {
            c.read_file("main", path)
                .await
                .ok()
                .map(|b| String::from_utf8_lossy(&b).into_owned())
        }
    };
    assert_eq!(read("README.md").await.as_deref(), Some("hello from git\n"));
    assert_eq!(read("manual/deep/guide.md").await.as_deref(), Some("# Guide\n"));
    assert_eq!(read("lib/c.rs").await.as_deref(), Some("b\n"));
    assert_eq!(read("x/inside.txt").await.as_deref(), Some("x is a directory now\n"));
    assert_eq!(read("lib/a.rs").await, None);

    // A merge, and a branch and a tag
    ok(&w, &["checkout", "-qb", "side"]).await;
    std::fs::write(w.join("side.txt"), "side\n").expect("write");
    commit_all(&w, "side").await;
    ok(&w, &["checkout", "-q", "main"]).await;
    std::fs::write(w.join("main.txt"), "main\n").expect("write");
    commit_all(&w, "main").await;
    ok(
        &w,
        &[
            "-c",
            "user.name=Grace",
            "-c",
            "user.email=grace@x",
            "merge",
            "-q",
            "--no-edit",
            "side",
        ],
    )
    .await;
    ok(&w, &["tag", "v1"]).await;
    ok(&w, &["push", "-q", "origin", "main", "side", "v1"]).await;
    let refs = ok(root, &["ls-remote", &format!("{url}/mono")]).await;
    let local = |r: &'static str| {
        let w = w.clone();
        async move { ok(&w, &["rev-parse", r]).await.trim().to_string() }
    };
    for (git_ref, rev) in [
        ("refs/heads/main", "main"),
        ("refs/heads/side", "side"),
        ("refs/tags/v1", "v1"),
    ] {
        assert!(
            refs.contains(&format!("{}\t{git_ref}", local(rev).await)),
            "{git_ref}: {refs}"
        );
    }
    // A fresh clone has exactly the pushed history
    ok(root, &["clone", "-q", "--mirror", &format!("{url}/mono"), "m"]).await;
    let m = root.join("m");
    ok(&m, &["fsck", "--strict", "--no-dangling"]).await;
    assert_eq!(
        ok(&m, &["log", "--format=%H %P %an %s", "main"]).await,
        ok(&w, &["log", "--format=%H %P %an %s", "main"]).await
    );

    // Someone else lands first: a plain push is refused, a forced one wins
    let b = c
        .changeset(Some(
            c.resolve_ref("main").await.expect("main").expect("main").changeset,
        ))
        .put("other.txt", "other\n")
        .message("from scn\n")
        .create()
        .await
        .expect("commit");
    c.land("main", &b.id).await.expect("land");
    std::fs::write(w.join("late.txt"), "late\n").expect("write");
    commit_all(&w, "late").await;
    let e = fails(&w, &["push", "-q", "origin", "main"]).await;
    assert!(e.contains("rejected") || e.contains("fetch first"), "{e}");
    ok(
        &w,
        &[
            "-c",
            "user.name=Grace",
            "-c",
            "user.email=grace@x",
            "pull",
            "-q",
            "--rebase",
            "origin",
            "main",
        ],
    )
    .await;
    ok(&w, &["push", "-q", "origin", "main"]).await;
    assert_eq!(read("other.txt").await.as_deref(), Some("other\n"));
    assert_eq!(read("late.txt").await.as_deref(), Some("late\n"));
    ok(&w, &["reset", "-q", "--hard", "HEAD~2"]).await;
    ok(&w, &["push", "-q", "--force", "origin", "main"]).await;
    assert_eq!(read("late.txt").await, None);
    assert_eq!(c.git_sha("main").await.expect("sha"), Some(local("HEAD").await));

    // Deleting a branch; an annotated tag; a ref outside heads and tags
    ok(&w, &["push", "-q", "origin", ":side"]).await;
    assert!(
        !ok(root, &["ls-remote", &format!("{url}/mono")])
            .await
            .contains("refs/heads/side")
    );
    ok(
        &w,
        &[
            "-c",
            "user.name=Grace",
            "-c",
            "user.email=grace@x",
            "tag",
            "-a",
            "-m",
            "annotated",
            "v2",
        ],
    )
    .await;
    ok(&w, &["push", "-q", "origin", "v2"]).await;
    let tags = c.list_tags().await.expect("tags");
    let v2 = tags.iter().find(|t| t.name == "v2").expect("v2");
    let note = v2.annotation.as_ref().expect("annotated");
    assert_eq!(
        (note.message.as_str(), note.tagger.name.as_str()),
        ("annotated\n", "Grace")
    );
    // Fetched back as the same tag object, peeled to its commit
    let listed = ok(root, &["ls-remote", &format!("{url}/mono")]).await;
    let tag_sha = local("v2").await;
    assert!(listed.contains(&format!("{tag_sha}\trefs/tags/v2\n")), "{listed}");
    assert!(
        listed.contains(&format!("{}\trefs/tags/v2^{{}}", local("v2^{}").await)),
        "{listed}"
    );
    // One made in Scion comes out as a tag object too
    c.create_annotated_tag("v3", &v2.target, "made in Scion", None)
        .await
        .expect("scion tag");
    for v in ["0", "2"] {
        let dir = format!("t{v}");
        ok(
            root,
            &[
                "-c",
                &format!("protocol.version={v}"),
                "clone",
                "-q",
                &format!("{url}/mono"),
                &dir,
            ],
        )
        .await;
        let t = root.join(&dir);
        assert_eq!(ok(&t, &["rev-parse", "v2"]).await.trim(), tag_sha, "protocol {v}");
        assert_eq!(ok(&t, &["cat-file", "-t", "v3"]).await.trim(), "tag");
        assert!(
            ok(&t, &["cat-file", "tag", "v3"])
                .await
                .ends_with("\n\nmade in Scion\n")
        );
        ok(&t, &["fsck", "--strict", "--no-dangling"]).await;
    }
    // Deleting it names the tag object; a tag of a tree is refused
    ok(&w, &["push", "-q", "origin", ":refs/tags/v2"]).await;
    assert!(c.list_tags().await.expect("tags").iter().all(|t| t.name != "v2"));
    ok(
        &w,
        &[
            "-c",
            "user.name=Grace",
            "-c",
            "user.email=grace@x",
            "tag",
            "-a",
            "-m",
            "a tree",
            "t1",
            "HEAD^{tree}",
        ],
    )
    .await;
    let e = fails(&w, &["push", "origin", "t1"]).await;
    assert!(e.contains("only tags of commits are supported"), "{e}");
    let e = fails(&w, &["push", "origin", "v2:refs/heads/from-tag"]).await;
    assert!(e.contains("can only be pushed to refs/tags/"), "{e}");
    let e = fails(&w, &["push", "origin", "HEAD:refs/notes/x"]).await;
    assert!(e.contains("only refs/heads/* and refs/tags/* can be pushed"), "{e}");

    // A signed commit keeps its SHA
    let raw = ok(&w, &["cat-file", "commit", "HEAD"]).await;
    let (headers, _) = raw.split_once("\n\n").expect("commit");
    let tree = headers.lines().next().expect("tree");
    let signed = format!(
        "{tree}\nparent {}\nauthor Grace <grace@x> 1600000000 +0000\ncommitter Grace <grace@x> 1600000000 +0000\n\
         gpgsig -----BEGIN PGP SIGNATURE-----\n \n abc\n -----END PGP SIGNATURE-----\n\nsigned\n",
        local("HEAD").await
    );
    std::fs::write(root.join("signed.txt"), signed).expect("write");
    let sha = ok(
        &w,
        &[
            "hash-object",
            "-t",
            "commit",
            "-w",
            root.join("signed.txt").to_str().expect("path"),
        ],
    )
    .await;
    ok(
        &w,
        &["push", "-q", "origin", &format!("{}:refs/heads/main", sha.trim())],
    )
    .await;
    assert_eq!(c.git_sha("main").await.expect("sha").as_deref(), Some(sha.trim()));
    ok(&m, &["fetch", "-q", "origin", "+refs/heads/*:refs/heads/*"]).await;
    assert_eq!(ok(&m, &["rev-parse", "main"]).await.trim(), sha.trim());
    ok(&m, &["fsck", "--strict", "--no-dangling"]).await;
}

/// Number of delta entries in the packs of a repository.
async fn deltas(dir: &Path) -> usize {
    let mut n = 0;
    for e in std::fs::read_dir(dir.join("objects/pack")).expect("packs").flatten() {
        let p = e.path();
        if p.extension().is_some_and(|x| x == "idx") {
            let out = ok(dir, &["verify-pack", "-v", p.to_str().expect("path")]).await;
            n += out.lines().filter(|l| l.split_whitespace().count() >= 7).count();
        }
    }
    n
}

/// Packs carry deltas: a clone against earlier versions in the pack, a fetch against objects
/// the client has (a thin pack).
#[tokio::test(flavor = "multi_thread")]
async fn packs_send_changed_files_as_deltas() {
    if !have_git() {
        eprintln!("git not installed; skipping");
        return;
    }
    let store = Arc::new(MemStore::new());
    store.create_repo("mono").await.expect("repo");
    let (url, _stop) = start(ServerConfig::default(), store).await;
    let c = Client::builder()
        .endpoint(&url)
        .repo("mono")
        .build()
        .await
        .expect("connect");
    let text = |edit: usize| -> String {
        (0..3000)
            .map(|i| {
                if i == edit {
                    "an edited line\n".to_string()
                } else {
                    format!("line {i} of a long file\n")
                }
            })
            .collect()
    };
    let mut parent = None;
    let mut ids = Vec::new();
    // The last version reverts big.txt to the second: its base, the third, came from it. And
    // demo/ changes back and forth, around a file that never changes.
    for (i, edit) in [usize::MAX, 10, 2000, 10].into_iter().enumerate() {
        let mut b = c
            .changeset(parent)
            .put("big.txt", text(edit))
            .put(format!("dir{i}/small.txt"), "x\n")
            .put("demo/m.txt", if i % 2 == 0 { "a\n" } else { "b\n" });
        if i == 0 {
            b = b.put("demo/run.sh", "run\n");
        }
        let cs = b.message(format!("v{i}\n")).create().await.expect("commit");
        c.land("main", &cs.id).await.expect("land");
        parent = Some(cs.id);
        ids.push(cs.id);
    }
    let tmp = tempfile::tempdir().expect("tmp");
    let root = tmp.path();
    ok(root, &["clone", "-q", "--bare", &format!("{url}/mono"), "full.git"]).await;
    let full = root.join("full.git");
    assert!(deltas(&full).await >= 2, "the two edits of big.txt are deltas");
    let size: u64 = std::fs::read_dir(full.join("objects/pack"))
        .expect("packs")
        .flatten()
        .filter(|e| e.path().extension().is_some_and(|x| x == "pack"))
        .map(|e| e.metadata().expect("meta").len())
        .sum();
    assert!(size < 40_000, "four versions of a 70 KB file in {size} bytes");
    ok(&full, &["fsck", "--strict", "--no-dangling"]).await;

    // A fetch of one new version: a thin pack, whose delta names the client's copy
    ok(
        root,
        &[
            "clone",
            "-q",
            "--bare",
            "--depth",
            "1",
            &format!("{url}/mono"),
            "thin.git",
        ],
    )
    .await;
    let thin = root.join("thin.git");
    let cs = c
        .changeset(parent)
        .put("big.txt", text(2999))
        .message("v4\n")
        .create()
        .await
        .expect("commit");
    c.land("main", &cs.id).await.expect("land");
    let before = deltas(&thin).await;
    ok(
        &thin,
        &["-c", "fetch.unpackLimit=1", "fetch", "-q", "origin", "main:main"],
    )
    .await;
    assert!(deltas(&thin).await > before, "the new version came as a delta");
    ok(&thin, &["fsck", "--no-dangling"]).await;
    // The same over protocol v0
    let v0 = [
        "-c",
        "protocol.version=0",
        "-c",
        "transfer.unpackLimit=1",
        "clone",
        "-q",
        "--bare",
    ];
    ok(root, &[&v0[..], &[&format!("{url}/mono"), "v0.git"]].concat()).await;
    let n = deltas(&root.join("v0.git")).await;
    assert!(n >= 3, "{n} deltas");
}

/// Partial clones: files left out, then fetched by SHA when git needs them.
#[tokio::test(flavor = "multi_thread")]
async fn partial_clones_fetch_files_later() {
    if !have_git() {
        eprintln!("git not installed; skipping");
        return;
    }
    let store = Arc::new(MemStore::new());
    store.create_repo("mono").await.expect("repo");
    let (url, _stop) = start(ServerConfig::default(), store).await;
    let c = Client::builder()
        .endpoint(&url)
        .repo("mono")
        .build()
        .await
        .expect("connect");
    let a = c
        .changeset(None)
        .put("small.txt", "small\n")
        .put("docs/big.txt", "big ".repeat(1000))
        .message("one\n")
        .create()
        .await
        .expect("commit");
    c.land("main", &a.id).await.expect("land");
    let b = c
        .changeset(Some(a.id))
        .put("docs/big.txt", "bigger ".repeat(1000))
        .message("two\n")
        .create()
        .await
        .expect("commit");
    c.land("main", &b.id).await.expect("land");
    let tmp = tempfile::tempdir().expect("tmp");
    let root = tmp.path();
    let missing = |dir: std::path::PathBuf| async move {
        ok(&dir, &["rev-list", "--objects", "--all", "--missing=print"])
            .await
            .lines()
            .filter(|l| l.starts_with('?'))
            .count()
    };
    for (dir, version) in [("p2", "2"), ("p0", "0")] {
        let v = format!("protocol.version={version}");
        // No files at all: the checkout fetches the two it needs
        ok(
            root,
            &[
                "-c",
                &v,
                "clone",
                "-q",
                "--no-checkout",
                "--filter=blob:none",
                &format!("{url}/mono"),
                dir,
            ],
        )
        .await;
        let w = root.join(dir);
        assert_eq!(
            missing(w.clone()).await,
            3,
            "the three versions of two files are missing"
        );
        ok(&w, &["-c", &v, "checkout", "-q", "main"]).await;
        assert_eq!(std::fs::read_to_string(w.join("small.txt")).expect("read"), "small\n");
        assert_eq!(missing(w.clone()).await, 1, "the old big.txt is still missing");
        // History needs the old version: fetched on demand
        let diff = ok(&w, &["-c", &v, "log", "-p", "--format=%s"]).await;
        assert!(diff.contains("+bigger"), "{diff}");
        assert_eq!(missing(w.clone()).await, 0);
    }
    // A size limit: the small file comes, the big ones do not
    ok(
        root,
        &[
            "clone",
            "-q",
            "--no-checkout",
            "--filter=blob:limit=100",
            &format!("{url}/mono"),
            "lim",
        ],
    )
    .await;
    assert_eq!(missing(root.join("lim")).await, 2);
    let e = fails(root, &["clone", "-q", "--filter=tree:0", &format!("{url}/mono"), "t0"]).await;
    assert!(e.contains("not supported"), "{e}");
}

/// The HTTP gateway must carry the original credential into Land's cluster forwarding.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authenticated_git_push_through_follower_reauthenticates_on_leader() {
    assert!(have_git(), "this regression requires Git");
    let store = Arc::new(MemStore::new());
    store.create_repo("mono").await.expect("repo");
    let auth = GuardConfig {
        required: true,
        auth: AuthConfig::parse("[token]\nissuer = \"https://scion.test\"\n").expect("auth"),
        signing_key_pem: Some(scion_api::scion_auth::token::generate_signing_key()),
    };
    let guard = Guard::build(auth.clone(), store.clone(), Arc::new(|_: &str| None)).expect("guard");
    guard
        .set_policy("[[rule]]\nsubjects = [\"user:ada\"]\nrepos = [\"mono\"]\nactions = [\"land\"]\n")
        .await
        .expect("policy");
    let token = guard
        .create_token("pat", "ada", vec![], "cluster-git", None)
        .await
        .expect("token")
        .0;
    let config = || ServerConfig {
        auth: auth.clone(),
        cluster: Some(scion_land::ClusterConfig::new("assigned-on-bind")),
        cluster_secret: Some("git-cluster-test-secret".into()),
        ..ServerConfig::default()
    };
    let (leader, _a) = start(config(), store.clone()).await;
    let (follower, _b) = start(config(), store.clone()).await;
    let client = Client::builder()
        .endpoint(&leader)
        .repo("mono")
        .auth(Auth::Bearer(token.clone()))
        .build()
        .await
        .expect("client");
    let base = client
        .changeset(None)
        .put("a.txt", "base\n")
        .message("base")
        .create()
        .await
        .expect("base");
    client.land("main", &base.id).await.expect("leader land");
    let directory = tempfile::tempdir().expect("tempdir");
    let header = format!("http.extraHeader=Authorization: Bearer {token}");
    ok(
        directory.path(),
        &["-c", &header, "clone", "-q", &format!("{follower}/mono"), "work"],
    )
    .await;
    let work = directory.path().join("work");
    for mode in ["bearer", "basic"] {
        std::fs::write(work.join("a.txt"), mode).expect("write");
        commit_all(&work, mode).await;
        let before = store.get_ref("mono", "main").await.expect("ref").expect("main");
        let missing = git(&work, &["push", "origin", "HEAD:main"]).await;
        assert!(!missing.status.success(), "missing credential push accepted");
        let invalid = git(
            &work,
            &[
                "-c",
                "http.extraHeader=Authorization: Bearer invalid",
                "push",
                "origin",
                "HEAD:main",
            ],
        )
        .await;
        assert!(!invalid.status.success(), "invalid credential push accepted");
        assert_eq!(
            store.get_ref("mono", "main").await.expect("ref").expect("main").target,
            before.target
        );
        let output = if mode == "bearer" {
            git(&work, &["-c", &header, "push", "-q", "origin", "HEAD:main"]).await
        } else {
            let remote = format!("http://git:{token}@{}/mono", follower.trim_start_matches("http://"));
            git(&work, &["push", "-q", &remote, "HEAD:main"]).await
        };
        assert!(
            output.status.success(),
            "authenticated {mode} push through follower failed: {}",
            String::from_utf8_lossy(&output.stderr).replace(&token, "<redacted>")
        );
        assert_eq!(
            client.read_file("main", "a.txt").await.expect("read").as_ref(),
            mode.as_bytes()
        );
        assert_eq!(
            client.git_sha("main").await.expect("sha").as_deref(),
            Some(ok(&work, &["rev-parse", "HEAD"]).await.trim())
        );
        let leases = store.list_leases().await.expect("leases");
        assert!(
            leases
                .iter()
                .any(|(scope, lease)| scope == "land:4:mono:main" && lease.holder == leader),
            "push must have forwarded; original leader still owns lease"
        );
    }
}

/// A repository whose history contains gitlinks (submodules) that HEAD no longer has can be pushed
/// unmodified, served by git with identical object SHAs (passing `git fsck --strict`), and read by
/// `scn` / native Scion clients. Pushing a branch whose tip still holds a gitlink is refused.
#[tokio::test(flavor = "multi_thread")]
async fn git_push_and_clone_with_historical_submodules() {
    if !have_git() {
        eprintln!("git not installed; skipping");
        return;
    }
    let store = Arc::new(MemStore::new());
    store.create_repo("infra").await.expect("repo");
    let (url, _stop) = start(ServerConfig::default(), store.clone()).await;
    let c = Client::builder()
        .endpoint(&url)
        .repo("infra")
        .build()
        .await
        .expect("connect");

    let tmp = tempfile::tempdir().expect("tmp");
    let root = tmp.path();
    let src = root.join("src");
    std::fs::create_dir(&src).expect("mkdir");
    ok(&src, &["init", "-q", "-b", "main"]).await;

    // C0: initial regular files (including a file that will become a gitlink and back)
    std::fs::create_dir_all(src.join("src")).expect("mkdir");
    std::fs::create_dir_all(src.join("libs")).expect("mkdir");
    std::fs::write(src.join("README.md"), "v0\n").expect("write");
    std::fs::write(src.join("src/old.txt"), "regular file\n").expect("write");
    std::fs::write(src.join("libs/keep.txt"), "keep\n").expect("write");
    std::fs::write(src.join("infra-blocks-specs-extra.txt"), "sort order check\n").expect("write");
    commit_all(&src, "c0: initial").await;

    // C1: add root gitlink, gitlink-only nested dir, and gitlink alongside files
    let sub1 = "1111111111111111111111111111111111111111";
    let sub2 = "2222222222222222222222222222222222222222";
    let sub3 = "3333333333333333333333333333333333333333";
    ok(
        &src,
        &[
            "update-index",
            "--add",
            "--cacheinfo",
            &format!("160000,{sub1},infra-blocks-specs"),
        ],
    )
    .await;
    ok(
        &src,
        &[
            "update-index",
            "--add",
            "--cacheinfo",
            &format!("160000,{sub2},vendor/nested-sub"),
        ],
    )
    .await;
    ok(
        &src,
        &[
            "update-index",
            "--add",
            "--cacheinfo",
            &format!("160000,{sub3},libs/sub"),
        ],
    )
    .await;
    ok(
        &src,
        &[
            "-c",
            "user.name=Grace",
            "-c",
            "user.email=grace@x",
            "commit",
            "-qm",
            "c1: add submodules",
        ],
    )
    .await;
    let c1_sha = ok(&src, &["rev-parse", "HEAD"]).await.trim().to_string();

    // C2: modify README.md without touching gitlinks (tests inheritance across unchanged subtrees)
    std::fs::write(src.join("README.md"), "v2\n").expect("write");
    ok(&src, &["add", "README.md"]).await;
    ok(
        &src,
        &[
            "-c",
            "user.name=Grace",
            "-c",
            "user.email=grace@x",
            "commit",
            "-qm",
            "c2: edit readme while keeping submodules",
        ],
    )
    .await;

    // C3: update ONLY root gitlink SHA (identical Scion root_tree, different git root tree)
    let sub1_v2 = "4444444444444444444444444444444444444444";
    ok(
        &src,
        &[
            "update-index",
            "--cacheinfo",
            &format!("160000,{sub1_v2},infra-blocks-specs"),
        ],
    )
    .await;
    ok(
        &src,
        &[
            "-c",
            "user.name=Grace",
            "-c",
            "user.email=grace@x",
            "commit",
            "-qm",
            "c3: bump submodule pointer only",
        ],
    )
    .await;

    // C4: replace gitlink `libs/sub` with a real directory `libs/sub/inlined.txt`, and replace
    // regular file `src/old.txt` with a gitlink.
    ok(&src, &["rm", "-q", "--cached", "libs/sub"]).await;
    std::fs::create_dir_all(src.join("libs/sub")).expect("mkdir");
    std::fs::write(src.join("libs/sub/inlined.txt"), "inlined\n").expect("write");
    ok(&src, &["add", "libs/sub/inlined.txt"]).await;
    ok(&src, &["rm", "-q", "-f", "src/old.txt"]).await;
    ok(
        &src,
        &[
            "update-index",
            "--add",
            "--cacheinfo",
            &format!("160000,{sub2},src/old.txt"),
        ],
    )
    .await;
    ok(
        &src,
        &[
            "-c",
            "user.name=Grace",
            "-c",
            "user.email=grace@x",
            "commit",
            "-qm",
            "c4: gitlink to dir and file to gitlink",
        ],
    )
    .await;

    // C5: signed commit while gitlinks are present
    let raw = ok(&src, &["cat-file", "commit", "HEAD"]).await;
    let (headers, _) = raw.split_once("\n\n").expect("commit");
    let tree = headers.lines().next().expect("tree");
    let signed = format!(
        "{tree}\nparent {}\nauthor Grace <grace@x> 1600000000 +0000\ncommitter Grace <grace@x> 1600000000 +0000\n\
         gpgsig -----BEGIN PGP SIGNATURE-----\n \n abc\n -----END PGP SIGNATURE-----\n\nc5: signed with submodules\n",
        ok(&src, &["rev-parse", "HEAD"]).await.trim()
    );
    std::fs::write(root.join("signed-sub.txt"), signed).expect("write");
    let signed_sha = ok(
        &src,
        &[
            "hash-object",
            "-t",
            "commit",
            "-w",
            root.join("signed-sub.txt").to_str().expect("path"),
        ],
    )
    .await;
    ok(&src, &["reset", "-q", "--soft", signed_sha.trim()]).await;

    // C6: replace `src/old.txt` gitlink back to a regular file, and remove remaining gitlinks
    ok(&src, &["rm", "-q", "--cached", "src/old.txt"]).await;
    std::fs::create_dir_all(src.join("src")).expect("mkdir");
    std::fs::write(src.join("src/old.txt"), "back to file\n").expect("write");
    ok(&src, &["add", "src/old.txt"]).await;
    ok(&src, &["rm", "-q", "--cached", "infra-blocks-specs"]).await;
    ok(&src, &["rm", "-q", "--cached", "vendor/nested-sub"]).await;
    ok(
        &src,
        &[
            "-c",
            "user.name=Grace",
            "-c",
            "user.email=grace@x",
            "commit",
            "-qm",
            "c6: remove all submodules",
        ],
    )
    .await;
    let head_sha = ok(&src, &["rev-parse", "HEAD"]).await.trim().to_string();

    // Push unmodified main (HEAD has no submodules; history has several)
    ok(&src, &["remote", "add", "origin", &format!("{url}/infra")]).await;
    ok(&src, &["push", "-q", "origin", "main"]).await;

    // Verify Scion sees the exact HEAD SHA and HEAD files (without removed submodules)
    assert_eq!(
        c.git_sha("main").await.expect("sha").as_deref(),
        Some(head_sha.as_str())
    );
    assert_eq!(c.read_file("main", "README.md").await.expect("read").as_ref(), b"v2\n");
    assert_eq!(
        c.read_file("main", "libs/sub/inlined.txt")
            .await
            .expect("read")
            .as_ref(),
        b"inlined\n"
    );
    assert_eq!(
        c.read_file("main", "src/old.txt").await.expect("read").as_ref(),
        b"back to file\n"
    );
    assert!(c.read_file("main", "infra-blocks-specs").await.is_err());

    // Clone back over both protocol v2 and v0 and verify every git object matches byte-for-byte
    let src_objects = ok(&src, &["cat-file", "--batch-all-objects", "--batch-check"]).await;
    for (dir, version) in [("mirror-v2", "2"), ("mirror-v0", "0")] {
        ok(
            root,
            &[
                "-c",
                &format!("protocol.version={version}"),
                "clone",
                "-q",
                "--mirror",
                &format!("{url}/infra"),
                dir,
            ],
        )
        .await;
        let m = root.join(dir);
        ok(&m, &["fsck", "--strict"]).await;
        assert_eq!(
            ok(&m, &["cat-file", "--batch-all-objects", "--batch-check"]).await,
            src_objects,
            "protocol {version} mirror objects must match original repo identically"
        );
        let ls = ok(&m, &["ls-tree", "-r", &c1_sha]).await;
        assert!(
            ls.contains(&format!("160000 commit {sub1}\tinfra-blocks-specs")),
            "{ls}"
        );
        assert!(ls.contains(&format!("160000 commit {sub2}\tvendor/nested-sub")), "{ls}");
        assert!(ls.contains(&format!("160000 commit {sub3}\tlibs/sub")), "{ls}");
    }

    // Shallow clone + unshallow pulls historical gitlinks cleanly
    ok(
        root,
        &["clone", "-q", "--depth", "1", &format!("{url}/infra"), "shallow"],
    )
    .await;
    let shallow = root.join("shallow");
    ok(&shallow, &["fetch", "-q", "--unshallow", "origin"]).await;
    ok(&shallow, &["fsck", "--strict"]).await;
    assert_eq!(ok(&shallow, &["rev-parse", "HEAD"]).await.trim(), head_sha);

    // Partial clone (--filter=blob:none) + checkout + log -p works cleanly
    ok(
        root,
        &[
            "clone",
            "-q",
            "--no-checkout",
            "--filter=blob:none",
            &format!("{url}/infra"),
            "partial",
        ],
    )
    .await;
    let partial = root.join("partial");
    ok(&partial, &["checkout", "-q", "main"]).await;
    assert_eq!(
        std::fs::read_to_string(partial.join("libs/sub/inlined.txt")).expect("read"),
        "inlined\n"
    );
    let diff = ok(&partial, &["log", "-p", "--format=%s"]).await;
    assert!(diff.contains("c6: remove all submodules"), "{diff}");

    // Landing a new native Scion commit on top of main works and git pull receives it
    let head_cs = c.resolve_ref("main").await.expect("main").expect("main").changeset;
    let next = c
        .changeset(Some(head_cs))
        .put("README.md", "v7 from scn\n")
        .message("c7: native scion commit\n")
        .create()
        .await
        .expect("commit");
    c.land("main", &next.id).await.expect("land");
    ok(&shallow, &["pull", "-q", "--ff-only"]).await;
    assert_eq!(
        std::fs::read_to_string(shallow.join("README.md")).expect("read"),
        "v7 from scn\n"
    );
    ok(&shallow, &["fsck", "--strict"]).await;

    // Pushing a branch whose tip STILL contains a submodule is refused
    let err = fails(&src, &["push", "origin", &format!("{c1_sha}:refs/heads/still-has-sub")]).await;
    assert!(
        err.contains("is a submodule; Scion repositories cannot hold submodules"),
        "{err}"
    );

    // Historical tags pointing at commits with submodules are allowed, and an incremental fetch
    // from a client that only has that historical gitlink commit to a commit that removes the
    // gitlink (sharing the exact same Scion root tree!) must send the gitlink-free tree cleanly.
    ok(&src, &["tag", "v-with-sub", &c1_sha]).await;
    ok(&src, &["push", "-q", "origin", "v-with-sub"]).await;
    // Create a branch off c1 that ONLY removes all submodules (identical Scion root_tree to c1!)
    // and push it in a second push (so c1 is already stored in the repo before this push).
    ok(&src, &["checkout", "-qb", "clean-from-c1", &c1_sha]).await;
    ok(&src, &["rm", "-q", "--cached", "infra-blocks-specs"]).await;
    ok(&src, &["rm", "-q", "--cached", "vendor/nested-sub"]).await;
    ok(&src, &["rm", "-q", "--cached", "libs/sub"]).await;
    ok(
        &src,
        &[
            "-c",
            "user.name=Grace",
            "-c",
            "user.email=grace@x",
            "commit",
            "-qm",
            "remove submodules directly from stored c1",
        ],
    )
    .await;
    let clean_sha = ok(&src, &["rev-parse", "HEAD"]).await.trim().to_string();
    ok(&src, &["push", "-q", "origin", "clean-from-c1"]).await;

    // Incremental fetch: clone only v-with-sub (depth/single-branch), then fetch clean-from-c1
    ok(
        root,
        &[
            "clone",
            "-q",
            "--bare",
            "--branch",
            "v-with-sub",
            "--single-branch",
            &format!("{url}/infra"),
            "inc.git",
        ],
    )
    .await;
    let inc = root.join("inc.git");
    ok(
        &inc,
        &[
            "fetch",
            "-q",
            "origin",
            "refs/heads/clean-from-c1:refs/heads/clean-from-c1",
        ],
    )
    .await;
    ok(&inc, &["fsck", "--strict"]).await;
    assert_eq!(ok(&inc, &["rev-parse", "clean-from-c1"]).await.trim(), clean_sha);

    // Merge commit involving a branch that had a gitlink, plus gitlink-only dir replaced by file
    ok(&src, &["checkout", "-q", "main"]).await;
    ok(&src, &["checkout", "-qb", "merge-side"]).await;
    ok(
        &src,
        &[
            "update-index",
            "--add",
            "--cacheinfo",
            &format!("160000,{sub1},onlysub/mod"),
        ],
    )
    .await;
    ok(
        &src,
        &[
            "-c",
            "user.name=Grace",
            "-c",
            "user.email=grace@x",
            "commit",
            "-qm",
            "side adds gitlink-only dir",
        ],
    )
    .await;
    ok(&src, &["checkout", "-q", "main"]).await;
    std::fs::write(src.join("main-only.txt"), "main\n").expect("write");
    ok(&src, &["add", "main-only.txt"]).await;
    ok(
        &src,
        &[
            "-c",
            "user.name=Grace",
            "-c",
            "user.email=grace@x",
            "commit",
            "-qm",
            "main diverges",
        ],
    )
    .await;
    ok(
        &src,
        &[
            "-c",
            "user.name=Grace",
            "-c",
            "user.email=grace@x",
            "merge",
            "-q",
            "--no-edit",
            "merge-side",
        ],
    )
    .await;
    // Replace gitlink-only dir `onlysub` with a regular file `onlysub`
    ok(&src, &["rm", "-q", "--cached", "onlysub/mod"]).await;
    let _ = std::fs::remove_dir_all(src.join("onlysub"));
    std::fs::write(src.join("onlysub"), "now a regular file\n").expect("write");
    ok(&src, &["add", "onlysub"]).await;
    ok(
        &src,
        &[
            "-c",
            "user.name=Grace",
            "-c",
            "user.email=grace@x",
            "commit",
            "-qm",
            "replace gitlink-only dir with regular file",
        ],
    )
    .await;
    let merged_head = ok(&src, &["rev-parse", "HEAD"]).await.trim().to_string();
    // Force-push main (since native scion commit c7 was landed earlier on main)
    ok(&src, &["push", "-q", "--force", "origin", "main"]).await;
    assert_eq!(
        c.git_sha("main").await.expect("sha").as_deref(),
        Some(merged_head.as_str())
    );
    assert_eq!(
        c.read_file("main", "onlysub").await.expect("read").as_ref(),
        b"now a regular file\n"
    );
    ok(
        root,
        &["clone", "-q", "--mirror", &format!("{url}/infra"), "mirror-merged"],
    )
    .await;
    ok(&root.join("mirror-merged"), &["fsck", "--strict"]).await;
}

/// A rejected git push (such as one whose branch tip still contains a submodule) must not write
/// unreferenced blobs to the blob store before failing.
#[tokio::test(flavor = "multi_thread")]
async fn rejected_git_push_with_head_submodule_writes_no_blobs() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    if !have_git() {
        eprintln!("git not installed; skipping");
        return;
    }

    struct PutCountingBlobs {
        inner: Arc<MemStore>,
        puts: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl scion_store::BlobStore for PutCountingBlobs {
        async fn put(&self, id: scion_object::ObjectId, data: bytes::Bytes) -> scion_store::Result<()> {
            self.puts.fetch_add(1, Ordering::SeqCst);
            self.inner.put(id, data).await
        }
        async fn put_many(&self, objects: &[(scion_object::ObjectId, bytes::Bytes)]) -> scion_store::Result<()> {
            self.puts.fetch_add(objects.len(), Ordering::SeqCst);
            self.inner.put_many(objects).await
        }
        async fn put_many_with_bases(&self, objects: &[scion_store::BlobWrite]) -> scion_store::Result<()> {
            self.puts.fetch_add(objects.len(), Ordering::SeqCst);
            self.inner.put_many_with_bases(objects).await
        }
        async fn get(&self, id: &scion_object::ObjectId) -> scion_store::Result<Option<bytes::Bytes>> {
            self.inner.get(id).await
        }
        async fn exists(&self, id: &scion_object::ObjectId) -> scion_store::Result<bool> {
            self.inner.exists(id).await
        }
    }

    let meta = Arc::new(MemStore::new());
    meta.create_repo("rejected").await.expect("repo");
    let blobs = Arc::new(PutCountingBlobs {
        inner: meta.clone(),
        puts: AtomicUsize::new(0),
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let url = format!("http://{}", listener.local_addr().expect("addr"));
    let app = App {
        config: Arc::new(ServerConfig {
            warm_record_cache: false,
            ..ServerConfig::default()
        }),
        meta: meta.clone(),
        blobs: blobs.clone(),
    };
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    tokio::spawn(serve(listener, app, async {
        let _ = rx.await;
    }));
    let _stop = tx;

    let tmp = tempfile::tempdir().expect("tmp");
    let src = tmp.path().join("src");
    std::fs::create_dir(&src).expect("mkdir");
    ok(&src, &["init", "-q", "-b", "main"]).await;
    // Create > 64 unique files so bulk blob pre-store (`BULK_BLOB_THRESHOLD = 64`) would trigger
    // if validation ran after pre-storing blobs.
    for i in 0..80 {
        std::fs::write(src.join(format!("f{i:03}.txt")), format!("blob payload {i}\n")).expect("write");
    }
    commit_all(&src, "many blobs").await;
    ok(
        &src,
        &[
            "update-index",
            "--add",
            "--cacheinfo",
            "160000,1111111111111111111111111111111111111111,live-sub",
        ],
    )
    .await;
    ok(
        &src,
        &[
            "-c",
            "user.name=Grace",
            "-c",
            "user.email=grace@x",
            "commit",
            "-qm",
            "head still has submodule",
        ],
    )
    .await;

    ok(&src, &["remote", "add", "origin", &format!("{url}/rejected")]).await;
    let err = fails(&src, &["push", "origin", "main"]).await;
    assert!(
        err.contains("path live-sub is a submodule; Scion repositories cannot hold submodules"),
        "{err}"
    );
    assert_eq!(
        blobs.puts.load(Ordering::SeqCst),
        0,
        "rejected receive-pack must not write unreferenced blobs to blob storage"
    );
}

/// An HTTP/2 reverse proxy that mirrors Envoy's `stream_idle_timeout` behavior: once upstream
/// sends `200 OK` response headers, if no DATA frame arrives within `idle_timeout`, the proxy
/// resets the downstream HTTP/2 stream with `INTERNAL_ERROR`.
async fn start_h2_idle_proxy(upstream_addr: String, idle_timeout: std::time::Duration) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind proxy");
    let addr = listener.local_addr().expect("proxy addr").to_string();
    tokio::spawn(async move {
        while let Ok((downstream, _)) = listener.accept().await {
            let upstream_addr = upstream_addr.clone();
            tokio::spawn(async move {
                let Ok(mut server) = h2::server::handshake(downstream).await else {
                    return;
                };
                let Ok(upstream_tcp) = tokio::net::TcpStream::connect(&upstream_addr).await else {
                    return;
                };
                let Ok((client, conn)) = h2::client::handshake(upstream_tcp).await else {
                    return;
                };
                tokio::spawn(async move {
                    let _ = conn.await;
                });
                while let Some(Ok((req, mut respond))) = server.accept().await {
                    let client = client.clone();
                    tokio::spawn(async move {
                        let (parts, mut req_body) = req.into_parts();
                        let mut body_bytes = Vec::new();
                        while let Some(Ok(chunk)) = req_body.data().await {
                            let _ = req_body.flow_control().release_capacity(chunk.len());
                            body_bytes.extend_from_slice(&chunk);
                        }
                        let Ok(mut ready) = client.ready().await else {
                            respond.send_reset(h2::Reason::INTERNAL_ERROR);
                            return;
                        };
                        let fwd = http::Request::from_parts(parts, ());
                        let end_of_stream = body_bytes.is_empty();
                        let Ok((resp_fut, mut send_req)) = ready.send_request(fwd, end_of_stream) else {
                            respond.send_reset(h2::Reason::INTERNAL_ERROR);
                            return;
                        };
                        if !end_of_stream {
                            let _ = send_req.send_data(bytes::Bytes::from(body_bytes), true);
                        }
                        let Ok(Ok(up_resp)) = tokio::time::timeout(idle_timeout, resp_fut).await else {
                            respond.send_reset(h2::Reason::INTERNAL_ERROR);
                            return;
                        };
                        let (up_parts, mut up_body) = up_resp.into_parts();
                        let down_resp = http::Response::from_parts(up_parts, ());
                        let Ok(mut down_send) = respond.send_response(down_resp, false) else {
                            return;
                        };
                        loop {
                            match tokio::time::timeout(idle_timeout, up_body.data()).await {
                                Ok(Some(Ok(chunk))) => {
                                    let _ = up_body.flow_control().release_capacity(chunk.len());
                                    if down_send.send_data(chunk, false).is_err() {
                                        return;
                                    }
                                }
                                Ok(None) => {
                                    let _ = down_send.send_data(bytes::Bytes::new(), true);
                                    return;
                                }
                                Ok(Some(Err(_))) | Err(_) => {
                                    down_send.send_reset(h2::Reason::INTERNAL_ERROR);
                                    return;
                                }
                            }
                        }
                    });
                }
            });
        }
    });
    addr
}

fn pkt_line(line: &str) -> Vec<u8> {
    format!("{:04x}{line}\n", line.len() + 5).into_bytes()
}

/// Regression test for ent-78i.23: `git clone --depth 1` over HTTP/2 through an Envoy-like proxy
/// with a stream idle timeout must not reset stream 5 with `INTERNAL_ERROR` during slow planning
/// or large-blob pack generation, and real `git` must accept the emitted side-band-2 keepalives.
#[tokio::test(flavor = "multi_thread")]
async fn shallow_clone_survives_http2_proxy_idle_timeout_and_large_blob() {
    use std::time::Duration;

    if !have_git() {
        eprintln!("git not installed; skipping");
        return;
    }

    struct SlowBlobs {
        inner: Arc<MemStore>,
        delay: Duration,
    }

    #[async_trait::async_trait]
    impl scion_store::BlobStore for SlowBlobs {
        async fn put(&self, id: scion_object::ObjectId, data: bytes::Bytes) -> scion_store::Result<()> {
            self.inner.put(id, data).await
        }
        async fn get(&self, id: &scion_object::ObjectId) -> scion_store::Result<Option<bytes::Bytes>> {
            tokio::time::sleep(self.delay).await;
            self.inner.get(id).await
        }
        async fn get_many(&self, ids: &[scion_object::ObjectId]) -> scion_store::Result<Vec<Option<bytes::Bytes>>> {
            tokio::time::sleep(self.delay).await;
            self.inner.get_many(ids).await
        }
        async fn exists(&self, id: &scion_object::ObjectId) -> scion_store::Result<bool> {
            self.inner.exists(id).await
        }
    }

    let store = Arc::new(MemStore::new());
    store.create_repo("infra").await.expect("repo");

    // Seed two commits with a 3-level tree and a blob larger than INLINE_PREPARE_BYTES (4 KiB).
    let (seed_url, _seed_stop) = start(ServerConfig::default(), store.clone()).await;
    let c = Client::builder()
        .endpoint(&seed_url)
        .repo("infra")
        .build()
        .await
        .expect("connect");
    let c1 = c
        .changeset(None)
        .put("base.txt", "base\n")
        .message("first\n")
        .create()
        .await
        .expect("c1");
    c.land("main", &c1.id).await.expect("land c1");
    let big_payload = "schema-metadata-line-0123456789abcdef\n".repeat(4096);
    let c2 = c
        .changeset(Some(c1.id))
        .put("shapefile/generated/aws/schema_metadata.json", big_payload.clone())
        .message("second\n")
        .create()
        .await
        .expect("c2");
    c.land("main", &c2.id).await.expect("land c2");
    let tip_sha = c.git_shas(&[c2.id]).await.expect("shas").remove(0);

    // Serve the same repo with a slow blob store so `plan_with_options` (3 tree levels x 2.1 s
    // = ~6.3 s) exceeds the proxy's 5.8 s stream idle timeout (while exceeding the 5 s keepalive).
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind slow");
    let slow_addr = listener.local_addr().expect("addr").to_string();
    let slow_url = format!("http://{slow_addr}");
    let app = App {
        config: Arc::new(ServerConfig {
            warm_record_cache: false,
            ..ServerConfig::default()
        }),
        meta: store.clone(),
        blobs: Arc::new(SlowBlobs {
            inner: store.clone(),
            delay: Duration::from_millis(2100),
        }),
    };
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    tokio::spawn(serve(listener, app, async {
        let _ = stop_rx.await;
    }));
    let _stop = stop_tx;

    let proxy_addr = start_h2_idle_proxy(slow_addr, Duration::from_millis(5800)).await;

    // 1. Replay the exact 3-stream HTTP/2 `git clone --depth 1` exchange over one h2 connection:
    //    stream 1 = GET /info/refs, stream 3 = POST ls-refs, stream 5 = POST fetch (deepen 1).
    let tcp = tokio::net::TcpStream::connect(&proxy_addr)
        .await
        .expect("connect proxy");
    let (client, conn) = h2::client::handshake(tcp).await.expect("h2");
    tokio::spawn(async move {
        let _ = conn.await;
    });

    // Stream 1: info/refs
    let mut ready = client.clone().ready().await.expect("ready 1");
    let (r1, _) = ready
        .send_request(
            http::Request::get(format!("http://{proxy_addr}/infra/info/refs?service=git-upload-pack"))
                .header("git-protocol", "version=2")
                .body(())
                .expect("r1"),
            true,
        )
        .expect("send 1");
    let r1 = r1.await.expect("resp 1");
    assert_eq!(r1.status(), http::StatusCode::OK);
    let mut b1 = r1.into_body();
    while let Some(c) = b1.data().await {
        let c = c.expect("chunk 1");
        let _ = b1.flow_control().release_capacity(c.len());
    }

    // Stream 3: ls-refs
    let mut ls_body = Vec::new();
    ls_body.extend_from_slice(&pkt_line("command=ls-refs"));
    ls_body.extend_from_slice(b"0001");
    ls_body.extend_from_slice(&pkt_line("symrefs"));
    ls_body.extend_from_slice(b"0000");
    let mut ready = client.clone().ready().await.expect("ready 3");
    let (r3, mut s3) = ready
        .send_request(
            http::Request::post(format!("http://{proxy_addr}/infra/git-upload-pack"))
                .header("git-protocol", "version=2")
                .header("content-type", "application/x-git-upload-pack-request")
                .body(())
                .expect("r3"),
            false,
        )
        .expect("send 3");
    s3.send_data(bytes::Bytes::from(ls_body), true).expect("data 3");
    let r3 = r3.await.expect("resp 3");
    assert_eq!(r3.status(), http::StatusCode::OK);
    let mut b3 = r3.into_body();
    while let Some(c) = b3.data().await {
        let c = c.expect("chunk 3");
        let _ = b3.flow_control().release_capacity(c.len());
    }

    // Stream 5: fetch --depth 1
    let mut fetch_body = Vec::new();
    fetch_body.extend_from_slice(&pkt_line("command=fetch"));
    fetch_body.extend_from_slice(&pkt_line("agent=git/2.54.0"));
    fetch_body.extend_from_slice(b"0001");
    fetch_body.extend_from_slice(&pkt_line("thin-pack"));
    fetch_body.extend_from_slice(&pkt_line("ofs-delta"));
    fetch_body.extend_from_slice(&pkt_line(&format!("want {tip_sha}")));
    fetch_body.extend_from_slice(&pkt_line("deepen 1"));
    fetch_body.extend_from_slice(&pkt_line("done"));
    fetch_body.extend_from_slice(b"0000");
    let mut ready = client.clone().ready().await.expect("ready 5");
    let (r5, mut s5) = ready
        .send_request(
            http::Request::post(format!("http://{proxy_addr}/infra/git-upload-pack"))
                .header("git-protocol", "version=2")
                .header("content-type", "application/x-git-upload-pack-request")
                .body(())
                .expect("r5"),
            false,
        )
        .expect("send 5");
    s5.send_data(bytes::Bytes::from(fetch_body), true).expect("data 5");
    let r5 = r5.await.expect("resp 5");
    assert_eq!(r5.status(), http::StatusCode::OK);
    let mut b5 = r5.into_body();
    let mut received = Vec::new();
    let mut keepalives = 0usize;
    while let Some(chunk) = b5.data().await {
        let chunk = chunk.expect("HTTP/2 stream 5 must not reset with INTERNAL_ERROR");
        if chunk.as_ref() == b"0005\x02" {
            keepalives += 1;
        }
        let _ = b5.flow_control().release_capacity(chunk.len());
        received.extend_from_slice(&chunk);
    }
    assert!(
        keepalives >= 1,
        "expected at least one side-band-2 keepalive on stream 5"
    );
    assert!(
        received.windows(b"packfile\n".len()).any(|w| w == b"packfile\n"),
        "expected packfile header in stream 5 response"
    );

    // 2. Verify real `git clone --depth 1` (both normal and `-q` / `no-progress`, v2 and v0)
    //    cleanly accepts the side-band-2 keepalive frames emitted during slow planning.
    let tmp = tempfile::tempdir().expect("tmp");
    for (dir, extra) in [
        ("v2-default", vec!["-c", "protocol.version=2", "clone", "--depth", "1"]),
        (
            "v2-quiet",
            vec!["-c", "protocol.version=2", "clone", "-q", "--depth", "1"],
        ),
        ("v0-default", vec!["-c", "protocol.version=0", "clone", "--depth", "1"]),
    ] {
        let mut args = extra;
        let repo_url = format!("{slow_url}/infra");
        args.push(&repo_url);
        args.push(dir);
        ok(tmp.path(), &args).await;
        let w = tmp.path().join(dir);
        assert_eq!(ok(&w, &["rev-list", "--count", "HEAD"]).await.trim(), "1");
        assert_eq!(
            std::fs::read_to_string(w.join(".git/shallow")).expect("shallow").trim(),
            tip_sha
        );
        assert_eq!(
            std::fs::read_to_string(w.join("shapefile/generated/aws/schema_metadata.json")).expect("read big"),
            big_payload
        );
        ok(&w, &["fsck", "--no-dangling"]).await;
    }
}

/// Server-side Land rebase of a signed git-pushed commit (which carries `git.commit`) strips the
/// stale raw git object so git clients can clone and fetch the rebased commit with valid identity.
#[tokio::test(flavor = "multi_thread")]
async fn land_rebase_of_signed_git_commit_is_cloneable() {
    if !have_git() {
        eprintln!("git not installed; skipping");
        return;
    }
    let store = Arc::new(MemStore::new());
    store.create_repo("mono").await.expect("repo");
    let (url, _stop) = start(ServerConfig::default(), store.clone()).await;
    let c = Client::builder()
        .endpoint(&url)
        .repo("mono")
        .build()
        .await
        .expect("connect");

    let base = c
        .changeset(None)
        .put("a.txt", "1\n")
        .put("b.txt", "1\n")
        .message("base\n")
        .create()
        .await
        .expect("base");
    c.land("main", &base.id).await.expect("land base");

    let tmp = tempfile::tempdir().expect("tmp");
    let root = tmp.path();
    let repo_url = format!("{url}/mono");
    ok(root, &["clone", "-q", &repo_url, "w"]).await;
    let w = root.join("w");
    let base_sha = ok(&w, &["rev-parse", "HEAD"]).await;
    let base_sha = base_sha.trim();

    // Build a signed git commit on top of `base` (carrying gpgsig -> stored with git.commit)
    // and push it to a feature branch.
    std::fs::write(w.join("a.txt"), "2\n").expect("write a");
    ok(&w, &["add", "a.txt"]).await;
    let tree_sha = ok(&w, &["write-tree"]).await;
    let tree_sha = tree_sha.trim();
    let signed = format!(
        "tree {tree_sha}\nparent {base_sha}\n\
         author Grace <grace@x> 1600000000 +0000\n\
         committer Grace <grace@x> 1600000000 +0000\n\
         gpgsig -----BEGIN PGP SIGNATURE-----\n \n abc\n -----END PGP SIGNATURE-----\n\n\
         signed feature\n"
    );
    let signed_file = root.join("signed.txt");
    std::fs::write(&signed_file, signed).expect("write signed");
    let signed_sha = ok(
        &w,
        &["hash-object", "-t", "commit", "-w", signed_file.to_str().expect("path")],
    )
    .await;
    let signed_sha = signed_sha.trim();
    ok(
        &w,
        &["push", "-q", "origin", &format!("{signed_sha}:refs/heads/feature")],
    )
    .await;
    assert_eq!(
        c.git_sha("feature").await.expect("feature sha").as_deref(),
        Some(signed_sha)
    );

    // Advance `main` with a disjoint commit so landing `feature` requires server-side rebase.
    let head = c
        .changeset(Some(base.id))
        .put("b.txt", "2\n")
        .message("main advance\n")
        .create()
        .await
        .expect("head");
    c.land("main", &head.id).await.expect("land head");
    let head_sha = c.git_shas(&[head.id]).await.expect("head sha").remove(0);

    // Server-side rebase the signed commit onto `main`.
    let signed_id = store
        .get_ref("mono", "feature")
        .await
        .expect("get feature ref")
        .expect("feature ref exists")
        .target;
    c.land("main", &signed_id).await.expect("land rebase signed");
    let landed_sha = c.git_sha("main").await.expect("main sha").expect("main sha some");
    assert_ne!(landed_sha, signed_sha, "rebased commit must get a new git SHA");

    // Git clients must be able to clone and fetch the rebased commit cleanly.
    ok(root, &["clone", "-q", &repo_url, "fresh"]).await;
    let fresh = root.join("fresh");
    assert_eq!(ok(&fresh, &["rev-parse", "HEAD"]).await.trim(), landed_sha);
    assert_eq!(ok(&fresh, &["rev-parse", "HEAD^"]).await.trim(), head_sha);
    assert_eq!(std::fs::read_to_string(fresh.join("a.txt")).expect("read a"), "2\n");
    assert_eq!(std::fs::read_to_string(fresh.join("b.txt")).expect("read b"), "2\n");
    let raw_rebased = ok(&fresh, &["cat-file", "commit", "HEAD"]).await;
    assert!(
        !raw_rebased.contains("gpgsig"),
        "rebased commit must not carry stale gpgsig"
    );
    ok(&fresh, &["fsck", "--strict", "--no-dangling"]).await;

    ok(&w, &["fetch", "-q", "origin", "main"]).await;
    assert_eq!(ok(&w, &["rev-parse", "FETCH_HEAD"]).await.trim(), landed_sha);
    ok(&w, &["fsck", "--strict", "--no-dangling"]).await;
}
