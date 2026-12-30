//! A configured URL can hold a credential in its userinfo, path or query.
//! An error or log line from a request to such a URL does not show it.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::config::{AuthConfig, ClientAuth, IntrospectionConfig, OidcConfig, WebhookConfig};
use crate::external::Jwks;
use crate::github::{GitHub, GitHubConfig, Teams};
use crate::guard::{AuthError, Guard, GuardConfig};
use crate::oidc::Oidc;
use crate::policy::{Action, Principal, Request};
use crate::remote::{AuthzWebhook, Introspection, Lookup};

/// The server closes the connection with no answer: the send fails.
const DROP: &str = "";
const STATUS: &str = "HTTP/1.1 500 X\r\ncontent-length: 0\r\nconnection: close\r\n\r\n";
/// The body ends before its content-length: the body read fails.
const CUT: &str = "HTTP/1.1 200 OK\r\ncontent-length: 50\r\nconnection: close\r\n\r\n{";
const NOT_JSON: &str = "HTTP/1.1 200 OK\r\ncontent-length: 5\r\nconnection: close\r\n\r\nplain";

const UNREAD: &str = "error decoding response body";
/// Each fault, and the text that the error must have.
const FAULTS: [(&str, &str); 4] = [
    (DROP, "error sending request"),
    (STATUS, "500"),
    (CUT, UNREAD),
    (NOT_JSON, UNREAD),
];

fn ok(body: &serde_json::Value) -> String {
    let body = body.to_string();
    format!(
        "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    )
}

/// Answers with the first route whose text is in the request target. Returns a URL with a sentinel in the
/// userinfo, the path and the query.
async fn server(routes: Vec<(&'static str, String)>) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            let mut buf = vec![0; 8192];
            let n = sock.read(&mut buf).await.unwrap_or(0);
            let head = String::from_utf8_lossy(&buf[..n]).into_owned();
            let target = head.split_whitespace().nth(1).unwrap_or("");
            assert!(target.contains("zqpath") && target.contains("zqquery"), "{target}");
            if let Some((_, reply)) = routes.iter().find(|(p, _)| target.contains(p)) {
                let _ = sock.write_all(reply.as_bytes()).await;
            }
        }
    });
    format!("http://u:zqpw@{addr}/zqpath?t=zqquery")
}

fn http() -> reqwest::Client {
    reqwest::Client::builder().no_proxy().build().expect("client")
}

fn lookup() -> Lookup {
    Arc::new(|_: &str| Some("x".to_owned()))
}

#[track_caller]
fn hidden(text: &str, what: &str, expected: &str) {
    assert!(text.contains(what), "{what}: {text}");
    assert!(text.contains(expected), "{what}: {text}");
    assert!(!text.contains("zq"), "{what}: {text}");
}

/// The error as a client gets it.
#[track_caller]
fn refused<T: std::fmt::Debug>(r: Result<T, impl Into<AuthError>>, what: &str, expected: &str) {
    let e: AuthError = r.expect_err(what).into();
    let user_status = what == "GitHub /user" && expected == "500";
    assert_eq!(matches!(e, AuthError::Invalid(_)), user_status, "{e:?}");
    assert_eq!(matches!(e, AuthError::Unavailable(_)), !user_status, "{e:?}");
    hidden(&e.to_string(), what, expected);
    hidden(&format!("{e:?}"), what, expected);
}

fn webhook(url: &str, fail_open: bool) -> WebhookConfig {
    WebhookConfig {
        name: "webhook".into(),
        url: url.to_owned(),
        timeout: Duration::from_secs(5),
        fail_open,
        ..WebhookConfig::default()
    }
}

#[tokio::test]
async fn redaction_jwks_introspection_webhook() {
    for (fault, expected) in FAULTS {
        let url = server(vec![("", fault.to_owned())]).await;
        let jwks = Jwks::new(url.clone(), http());
        refused(jwks.key(None).await.map(|_| ()), "JWKS", expected);

        let config = IntrospectionConfig {
            url: url.clone(),
            auth: ClientAuth::None,
            cache_ttl: Duration::ZERO,
            subject_claim: "username".into(),
            groups_claim: None,
        };
        let i = Introspection::new(config, http(), lookup());
        refused(i.verify("token").await, "introspection", expected);

        let w = AuthzWebhook::new(webhook(&url, false), http(), lookup());
        let r = w
            .allows(&Principal::anonymous(), &Request::repo("r", Action::Read))
            .await;
        hidden(&r.expect_err("fails"), "authz webhook", expected);
    }
}

#[tokio::test]
async fn redaction_oidc() {
    let oidc = |issuer: String| {
        let config = OidcConfig {
            issuer,
            client_id: "scn".into(),
            client_secret_env: None,
            scopes: Vec::new(),
            subject_claim: "sub".into(),
            groups_claim: None,
        };
        Oidc::new(config, http(), lookup())
    };
    for (fault, expected) in FAULTS {
        let issuer = server(vec![("", fault.to_owned())]).await;
        refused(oidc(issuer).start().await, "OIDC discovery", expected);

        // The discovery document gives the endpoints; they can hold a credential too
        let endpoint = server(vec![("", fault.to_owned())]).await;
        let discovery = |token: &str| {
            ok(&json!({
                "issuer": "i", "device_authorization_endpoint": endpoint, "token_endpoint": token, "jwks_uri": endpoint,
            }))
        };
        let o = oidc(server(vec![("", discovery(&endpoint))]).await);
        refused(o.start().await, "device authorization", expected);
        // This call reads the body of an error answer too
        let read = if fault == STATUS { UNREAD } else { expected };
        refused(o.poll("code").await, "token endpoint", read);
        // {"alg":"ES256"}.{}.
        let token = server(vec![("", ok(&json!({"id_token": "eyJhbGciOiJFUzI1NiJ9.e30.AA"})))]).await;
        let o = oidc(server(vec![("", discovery(&token))]).await);
        refused(o.poll("code").await, "JWKS", expected);
    }
}

fn github(url: String) -> GitHubConfig {
    GitHubConfig {
        client_id: "app".into(),
        subject_prefix: String::new(),
        scopes: Vec::new(),
        web_url: url.clone(),
        api_url: url,
        orgs: vec!["o".into()],
        token_env: Some("T".into()),
        refresh: None,
    }
}

#[tokio::test]
async fn redaction_github_login() {
    for (fault, expected) in FAULTS {
        let g = GitHub::new(github(server(vec![("", fault.to_owned())]).await), http());
        refused(g.start().await, "GitHub device code", expected);
        // This call does not look at the status
        let read = if fault == STATUS { UNREAD } else { expected };
        refused(g.poll("code").await, "GitHub access token", read);
        let routes = vec![
            ("/login/oauth/access_token", ok(&json!({"access_token": "t"}))),
            ("/user", fault.to_owned()),
        ];
        let g = GitHub::new(github(server(routes).await), http());
        refused(g.poll("code").await, "GitHub /user", expected);
    }
}

#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Log {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        self.0.lock().expect("log").extend_from_slice(b);
        Ok(b.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Log {
    fn take(&self) -> String {
        String::from_utf8(std::mem::take(&mut *self.0.lock().expect("log"))).expect("utf-8")
    }
}

/// The two places that log the error text: the GitHub teams refresh and a webhook with `on_error = "open"`.
#[tokio::test]
async fn redaction_logs() {
    // With one live subscriber, a parallel test with none can turn an event off for all threads
    let _ = tracing::subscriber::set_global_default(tracing_subscriber::registry());
    let log = Log::default();
    let writer = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);

    for (fault, expected) in FAULTS {
        // The log also holds ports and times, so "500" alone proves nothing
        let expected = if fault == STATUS { "HTTP 500" } else { expected };
        let url = server(vec![("", fault.to_owned())]).await;
        let teams = Teams::new(&github(url.clone()), http(), &*lookup())
            .expect("teams")
            .expect("orgs are set");
        assert!(teams.groups("alice").await.is_empty());
        let text = log.take();
        hidden(&text, "fetching GitHub teams failed", expected);
        hidden(&text, "/orgs/o/members", expected);

        let auth = AuthConfig {
            authz_webhook: Some(webhook(&url, true)),
            ..AuthConfig::default()
        };
        let config = GuardConfig {
            required: true,
            auth,
            signing_key_pem: None,
        };
        let g = Guard::build(config, Arc::new(scion_store::MemStore::new()), lookup()).expect("guard");
        g.reload_policy().await.expect("policy");
        let allowed = g
            .check(&Principal::anonymous(), &Request::repo("r", Action::Read))
            .await;
        assert_eq!(allowed, Ok(false), "the open webhook abstains and nothing else allows");
        hidden(&log.take(), "authz webhook unavailable", expected);
    }
}
