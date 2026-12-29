use super::*;
use std::io::Write;
use std::sync::Mutex;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

impl Write for Log {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().expect("log lock").extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Log {
    fn take(&self) -> String {
        String::from_utf8(std::mem::take(&mut *self.0.lock().expect("log lock"))).expect("UTF-8 log")
    }
}

fn capture(log: &Log) -> tracing::subscriber::DefaultGuard {
    let writer = log.clone();
    tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .without_time()
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .with_env_filter(module_path!().rsplit_once("::").expect("parent module").0)
            .finish(),
    )
}

fn excludes(text: &str, values: &[&str]) {
    for value in values {
        assert!(!text.contains(value), "diagnostic disclosed a forbidden value");
    }
}

#[test]
fn debug_fields() {
    for endpoint in [
        Some("http://userstub:passstub@hoststub/pathstub?q=querystub".into()),
        None,
    ] {
        let cfg = S3Config {
            endpoint: endpoint.clone(),
            bucket: "testbucket".into(),
            secret_access_key: "secretstub".into(),
            session_token: Some("sessionstub".into()),
            ..Default::default()
        };
        let target = S3Target {
            endpoint,
            bucket: cfg.bucket.clone(),
            provider: cfg.provider,
        };
        for text in [
            format!("{cfg:?}"),
            format!("{cfg:#?}"),
            format!("{target:?}"),
            format!("{target:#?}"),
        ] {
            assert!(text.contains("testbucket"));
            excludes(
                &text,
                &[
                    "userstub",
                    "passstub",
                    "hoststub",
                    "pathstub",
                    "querystub",
                    "secretstub",
                    "sessionstub",
                ],
            );
        }
    }
}

const DENIED: &str = "<Error><Code>AccessDenied</Code><Message>messagestub</Message></Error>";

async fn stub(responses: Vec<(&'static str, String)>) -> (String, tokio::task::JoinHandle<Vec<String>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind S3 stub");
    let endpoint = format!("http://{}/pathstub", listener.local_addr().expect("stub address"));
    let requests = tokio::spawn(async move {
        let mut requests = Vec::new();
        for (status, body) in responses {
            let (mut stream, _) = listener.accept().await.expect("accept S3 request");
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                request.push(stream.read_u8().await.expect("read S3 request headers"));
                assert!(request.len() < 16384);
            }
            let request = String::from_utf8(request).expect("UTF-8 request");
            requests.push(request.lines().next().expect("request line").into());
            let reply = format!(
                "HTTP/1.1 {status}\r\nConnection: close\r\nContent-Type: application/xml\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(reply.as_bytes()).await.expect("send S3 response");
        }
        requests
    });
    (endpoint, requests)
}

fn store(endpoint: String) -> ObjectBlobStore {
    ObjectBlobStore::s3(&S3Config {
        endpoint: Some(endpoint),
        bucket: "testbucket".into(),
        access_key_id: "testkey".into(),
        secret_access_key: "testsecret".into(),
        provider: S3Provider::Minio,
        max_retries: Some(0),
        ..Default::default()
    })
    .expect("build S3 store")
}

#[tokio::test]
async fn request_failures() {
    let (endpoint, requests) = stub(vec![
        ("403 Forbidden", DENIED.into()),
        ("403 Forbidden", DENIED.into()),
        (
            "200 OK",
            "<InitiateMultipartUploadResult><UploadId>testid</UploadId></InitiateMultipartUploadResult>".into(),
        ),
        ("403 Forbidden", DENIED.into()),
    ])
    .await;
    let endpoint = endpoint.replacen("http://", "http://userstub:passstub@", 1);
    let store = store(endpoint.clone());
    let log = Log::default();
    let _guard = capture(&log);
    let get = store
        .get_loose(&ObjectId::of_blob(b"test"))
        .await
        .expect_err("GET must fail");
    let list = store.bucket_exists().await.expect_err("list must fail");
    let path = Path::from("multipart");
    let mut upload = store.store.put_multipart(&path).await.expect("start multipart upload");
    abort_multipart(upload.as_mut(), &path).await;
    let requests = tokio::time::timeout(std::time::Duration::from_secs(5), requests)
        .await
        .expect("all four requests must reach the stub")
        .expect("S3 stub task");
    assert!(requests[0].starts_with("GET /pathstub/testbucket/"));
    assert!(requests[1].starts_with("GET /pathstub/testbucket?"));
    assert!(requests[1].contains("delimiter=") && requests[1].contains("prefix=objects"));
    assert!(requests[2].starts_with("POST /pathstub/testbucket/multipart?uploads"));
    assert!(requests[3].starts_with("DELETE /pathstub/testbucket/multipart?uploadId=testid"));
    let text = log.take();
    assert_eq!(text.lines().count(), 3);
    excludes(&text, &["userstub", "passstub", "pathstub", "messagestub"]);
    for (line, (label, category)) in text.lines().zip([
        ("get object", "permission denied"),
        ("list bucket", "storage request failed"),
        ("failed to abort multipart upload", "permission denied"),
    ]) {
        for field in ["WARN", label, category, "403", "AccessDenied"] {
            assert!(line.contains(field), "missing diagnostic field {field}");
        }
    }
    for (error, expected) in [
        (get, "get object: permission denied"),
        (list, "list bucket: storage request failed"),
    ] {
        assert!(matches!(&error, Error::Backend(message) if message == expected));
        excludes(
            &format!("{error} {error:?}"),
            &[
                &endpoint,
                "127.0.0.1",
                "userstub",
                "passstub",
                "pathstub",
                "messagestub",
                DENIED,
            ],
        );
    }
    excludes(
        &text,
        &[
            &endpoint,
            "127.0.0.1",
            "pathstub",
            "messagestub",
            DENIED,
            "Server returned",
        ],
    );
}

#[tokio::test]
async fn diagnostics() {
    let cases = [
        (
            "<?xml version=\"1.0\"?><Error><Code>InvalidRequest</Code><Message>messagestub</Message></Error>",
            Some("InvalidRequest"),
        ),
        ("", None),
        ("<Error><Code>secretstub</Code></Error>", None),
        (
            "<Error><Code>AccessDenied</Code><Code>InvalidRequest</Code></Error>",
            None,
        ),
        ("<Error><Message><Code>AccessDenied</Code></Message></Error>", None),
        ("<Error><Code>AccessDenied</Code>", None),
        ("<Error><Code>AccessDenied</Code></Error><Error/>", None),
        ("<Error><Code><Value>AccessDenied</Value></Code></Error>", None),
        (
            "<Error><Code>AccessDenied</Code><Message>&unknown;</Message></Error>",
            None,
        ),
        ("<Error><Message>http://hoststub/AccessDenied</Message></Error>", None),
        ("<Other><Code>AccessDenied</Code></Other>", None),
        ("<Error><Code><![CDATA[AccessDenied]]></Code></Error>", None),
        ("<!DOCTYPE Error><Error><Code>AccessDenied</Code></Error>", None),
    ];
    let log = Log::default();
    let _guard = capture(&log);
    for (body, code) in cases.into_iter().map(|(body, code)| (body.to_owned(), code)).chain([(
        format!(
            "<Error><Code>AccessDenied</Code><Message>{}</Message></Error>",
            "x".repeat(8192)
        ),
        None,
    )]) {
        let (endpoint, requests) = stub(vec![("400 Bad Request", body)]).await;
        assert!(store(endpoint).bucket_exists().await.is_err());
        assert_eq!(requests.await.expect("S3 stub task").len(), 1);
        let text = log.take();
        for field in ["list bucket", "storage request failed", "400"] {
            assert!(text.contains(field), "missing diagnostic field {field}");
        }
        if let Some(code) = code {
            assert!(text.contains(code));
        } else {
            excludes(&text, &["AccessDenied", "InvalidRequest"]);
        }
        excludes(
            &text,
            &[
                "pathstub",
                "secretstub",
                "messagestub",
                "hoststub",
                "<Error>",
                "Bad Request",
            ],
        );
    }
    let missing = "<Error><Code>NoSuchBucket</Code></Error>";
    let (endpoint, requests) = stub(vec![
        ("403 Forbidden", missing.into()),
        ("403 Forbidden", missing.into()),
    ])
    .await;
    let missing_bucket = store(endpoint);
    assert!(!missing_bucket.bucket_exists().await.expect("missing bucket check"));
    assert!(log.take().is_empty());
    assert!(missing_bucket.get_loose(&ObjectId::of_blob(b"test")).await.is_err());
    assert_eq!(requests.await.expect("S3 stub task").len(), 2);
    let text = log.take();
    assert!(text.contains("403") && text.contains("NoSuchBucket"));
    excludes(&text, &[missing]);
    let (endpoint, requests) = stub(vec![("699 Unknown", DENIED.into())]).await;
    assert!(store(endpoint).bucket_exists().await.is_err());
    assert_eq!(requests.await.expect("S3 stub task").len(), 1);
    let text = log.take();
    assert!(text.contains("list bucket") && text.contains("storage request failed"));
    excludes(&text, &["699", "AccessDenied"]);
    let _ = backend(
        "local check",
        object_store::Error::Generic {
            store: "test",
            source: std::io::Error::other("http://userstub:passstub@hoststub/403/AccessDenied?q=querystub").into(),
        },
    );
    let text = log.take();
    assert!(text.contains("local check") && text.contains("storage request failed"));
    excludes(
        &text,
        &["userstub", "passstub", "hoststub", "querystub", "403", "AccessDenied"],
    );
}
