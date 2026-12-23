//! No help output of `scion` shows the value of an environment variable: some hold credentials.

use std::collections::BTreeSet;
use std::process::Command;

/// Runs `scion` with only `env` set; returns the exit status and stdout plus stderr.
fn scion(args: &[String], env: &[(String, String)]) -> (bool, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_scion"))
        .args(args)
        .env_clear()
        .envs(env.iter().cloned())
        .output()
        .expect("run");
    let text = [out.stdout, out.stderr].concat();
    (out.status.success(), String::from_utf8_lossy(&text).into_owned())
}

/// The names in the `Commands:` section of a help text.
fn subcommands(help: &str) -> Vec<String> {
    help.lines()
        .skip_while(|l| *l != "Commands:")
        .skip(1)
        .take_while(|l| !l.is_empty())
        .filter(|l| l.starts_with("  ") && !l.starts_with("   "))
        .filter_map(|l| l.split_whitespace().next())
        .map(str::to_owned)
        .collect()
}

/// The names in the `[env: NAME]` and `[env: NAME=value]` parts of a help text.
fn env_names(help: &str) -> BTreeSet<String> {
    help.split("[env: ")
        .skip(1)
        .filter_map(|s| s.split(['=', ']']).next())
        .map(str::to_owned)
        .collect()
}

fn with(path: &[String], last: &str) -> Vec<String> {
    path.iter().cloned().chain([last.to_owned()]).collect()
}

#[test]
fn help_never_prints_env_values() {
    // Find every command and every variable from the help itself, so that new ones are included.
    let mut names = BTreeSet::new();
    let mut paths = Vec::new();
    let mut todo = vec![Vec::new()];
    while let Some(path) = todo.pop() {
        let (ok, help) = scion(&with(&path, "--help"), &[]);
        assert!(ok, "{path:?}: {help}");
        names.extend(env_names(&help));
        for name in subcommands(&help).into_iter().filter(|n| n != "help") {
            todo.push(with(&path, &name));
        }
        paths.push(path);
    }
    let create = ["admin", "token", "create"].map(str::to_owned).to_vec();
    assert!(paths.contains(&create), "{paths:?}");
    for name in ["SCION_META", "SCION_BLOBS", "SCION_EVENT_NATS", "SCION_CLUSTER_SECRET"] {
        assert!(names.contains(name), "{name} not in {names:?}");
    }

    // Help does not parse the values, so one form fits every variable.
    let env: Vec<_> = names
        .iter()
        .map(|n| (n.clone(), format!("postgres://scion:zqsecret-{n}@db/scion")))
        .collect();
    let mut leaks = Vec::new();
    for path in &paths {
        let mut via_help = vec!["help".to_owned()];
        via_help.extend(path.iter().cloned());
        for args in [with(path, "--help"), with(path, "-h"), via_help] {
            let (ok, help) = scion(&args, &env);
            assert!(ok, "{args:?}: {help}");
            assert!(
                help.contains("SCION_LOG_FORMAT"),
                "{args:?} does not name the variables"
            );
            if help.contains("zqsecret") {
                let shown: Vec<_> = names
                    .iter()
                    .filter(|n| help.contains(&format!("zqsecret-{n}@")))
                    .collect();
                leaks.push(format!("{}: {shown:?}", args.join(" ")));
            }
        }
    }
    assert!(leaks.is_empty(), "help prints values:\n{}", leaks.join("\n"));
}
